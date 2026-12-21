#include <okonomiyaki/runtime/scheduler.hpp>

#include "check.hpp"

#include <algorithm>
#include <barrier>
#include <latch>
#include <thread>
#include <vector>

namespace rt = okonomiyaki::runtime;
using rt::this_shard::transport;
using results = std::vector<rt::future<std::size_t>>;

// Start with a full inbox. Submit the second burst while part of the first
// one is already on the worker, then send no more signals.
void check_inbox(std::size_t limit) {
    rt::scheduler_options options;
    options.spin_limit = 0;
    options.inbox_budget = limit;
    rt::scheduler scheduler{1, options};
    std::latch entered{1}, start{1}, first{1}, resume{1};
    auto gate = scheduler.submit(0, [&]() -> rt::task<> {
        entered.count_down();
        start.wait();
        co_return;
    });
    entered.wait();
    const auto split = 3 * limit + 1;
    const auto count = split + limit + 2;
    std::size_t next = 0;
    results jobs;
    for (std::size_t i = 0; i < count; ++i) {
        if (i == split) {
            start.count_down();
            first.wait();
        }
        jobs.push_back(scheduler.submit(0, [&, i]() -> rt::task<std::size_t> {
            if (!i) {
                first.count_down();
                resume.wait();
            }
            const auto stats = transport();
            const auto round = i / limit + 1;
            CHECK(stats.inbox_admissions == 1 + std::min(round * limit, count));
            CHECK(stats.inbox_deferrals == std::min(round, (count - 1) / limit));
            CHECK(i == next++);
            co_return i;
        }));
    }
    resume.count_down();
    gate.get();
    for (std::size_t i = 0; i < count; ++i) {
        CHECK(jobs[i].get() == i);
    }
}

// A real local yielder keeps running between slices of a large burst, even
// if shutdown races the first admission. Only the worker touches completed.
void check_mixed_shutdown() {
    constexpr std::size_t count = 4096;
    rt::scheduler_options options;
    options.spin_limit = 0;
    options.inbox_budget = 7;
    rt::scheduler scheduler{1, options};
    std::latch entered{1}, start{1};
    std::size_t completed = 0;
    auto busy = scheduler.submit(0, [&]() -> rt::task<> {
        entered.count_down();
        start.wait();
        while (completed < count) {
            const auto before = completed;
            co_await rt::this_shard::yield();
            CHECK(completed - before <= options.inbox_budget);
        }
    });
    entered.wait();
    for (std::size_t i = 0; i < count; ++i) {
        scheduler.submit(0, [&, i]() -> rt::task<> {
            CHECK(completed++ == i);
            co_return;
        });
    }
    std::jthread closer([&] { scheduler.shutdown(); });
    start.count_down();
    busy.get();
    closer.join();
    CHECK(completed == count);
}

rt::task<results> make_results(std::size_t count) {
    results values;
    for (std::size_t i = 0; i < count; ++i) {
        rt::promise<std::size_t> source;
        values.push_back(source.get_future());
        source.set_value(i);
    }
    co_return values;
}

void check_external_returns(std::size_t budget) {
    rt::scheduler_options options;
    options.future_reclaim_budget = budget;
    rt::scheduler scheduler{1, options};
    const auto count = 3 * budget + 1;
    auto values = scheduler.submit(0, [count] { return make_results(count); }).get();
    std::latch entered{1}, resume{1};
    auto owner = scheduler.submit(0, [&]() -> rt::task<> {
        entered.count_down();
        resume.wait();
        // Allocating in the current turn must not poll the external stack.
        rt::promise<void> before_poll;
        CHECK(transport().future_reclaimed == 0);
        while (!transport().future_reclaimed) {
            co_await rt::this_shard::yield();
        }
        // The event loop takes one slice. Subsequent allocations may only
        // recycle one private slice each, including the partial tail.
        CHECK(transport().future_reclaimed == budget);
        for (std::size_t i = 2; i <= 5; ++i) {
            rt::promise<void> next;
            next.set_value();
            CHECK(transport().future_reclaimed == std::min(count, i * budget));
        }
        co_return;
    });
    entered.wait();
    for (std::size_t i = 0; i < count; ++i) {
        CHECK(values[i].get() == i);
    }
    resume.count_down();
    owner.get();
}

void check_spsc_returns(bool with_external, std::size_t budget, bool polling = false) {
    rt::scheduler_options options;
    options.future_reclaim_budget = budget;
    options.batch_size = 1;
    options.spin_limit = 0;
    if (polling) {
        options.make_pollers = [](std::size_t id) {
            std::vector<rt::poller> list;
            if (!id) {
                list.emplace_back([](rt::poll_phase phase) noexcept {
                    return phase == rt::poll_phase::draining ? rt::poll_result::drained
                                                             : rt::poll_result::idle;
                });
            }
            return list;
        };
    }
    rt::scheduler scheduler{2, options};
    const std::size_t count = polling ? 1025 : 33;
    const auto total = count + (with_external ? 11 : 0);
    auto values = scheduler.submit(0, [total] { return make_results(total); }).get();
    std::latch entered{1}, resume{1};
    auto gate = scheduler.submit(0, [&]() -> rt::task<> {
        entered.count_down();
        resume.wait();
        co_return;
    });
    entered.wait();
    // These returns must be picked up alongside the incoming SPSC batch,
    // even though the observer does not allocate another Future.
    for (std::size_t i = count; i < total; ++i) {
        CHECK(values[i].get() == i);
    }
    auto sender = scheduler.submit(1, [&]() -> rt::task<> {
        for (std::size_t i = 0; i < count; ++i) {
            CHECK(values[i].get() == i);
        }
        CHECK(transport().remote_frees == count);
        co_return;
    });
    sender.get();
    auto observer = scheduler.submit(0, [&]() -> rt::task<> {
        auto reclaimed = transport().future_reclaimed;
        if (polling) {
            // The peer list is detached, but its FIFO prefix is not ready.
            CHECK(!reclaimed && transport().remote_deferrals == 1);
            while (!reclaimed) {
                co_await rt::this_shard::yield();
                reclaimed = transport().future_reclaimed;
            }
            CHECK(transport().remote_deferrals == 2);
        }
        CHECK(reclaimed == options.future_reclaim_budget);
        while (reclaimed < total) {
            co_await rt::this_shard::yield();
            auto next = transport().future_reclaimed;
            CHECK(next - reclaimed <= options.future_reclaim_budget);
            reclaimed = next;
        }
        CHECK(reclaimed == total);
    });
    resume.count_down();
    gate.get();
    observer.get();
}

// Race the owner's last drain with returns, leaving a final state alive
// beyond the scheduler's lifetime.
void check_detach() {
    constexpr std::size_t count = 2049;
    results values;
    {
        rt::scheduler_options options;
        options.future_reclaim_budget = 1;
        rt::scheduler scheduler{1, options};
        values = scheduler.submit(0, [count] { return make_results(count); }).get();
        std::barrier start{5};
        std::vector<std::jthread> consumers;
        for (std::size_t k = 0; k < 4; ++k) {
            consumers.emplace_back([&, k] {
                start.arrive_and_wait();
                for (std::size_t i = k; i < count - 1; i += 4) {
                    CHECK(values[i].get() == i);
                }
            });
        }
        start.arrive_and_wait();
        scheduler.shutdown();
    }
    CHECK(values.back().get() == count - 1);
}

int main() {
    rt::scheduler_options options;
    options.inbox_budget = 0;
    expect_throw<std::invalid_argument>([&] { rt::scheduler invalid{1, options}; });
    options.inbox_budget = 1;
    options.future_reclaim_budget = 0;
    expect_throw<std::invalid_argument>([&] { rt::scheduler invalid{1, options}; });
    for (auto limit : {1U, 3U, 16U, 32U}) {
        check_inbox(limit);
        check_external_returns(limit);
    }
    check_mixed_shutdown();
    check_spsc_returns(false, 5);
    check_spsc_returns(true, 5);
    check_spsc_returns(true, 1);
    check_spsc_returns(false, 5, true);
    check_detach();
}
