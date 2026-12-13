#include <okonomiyaki/runtime/scheduler.hpp>

#include "check.hpp"

#include <algorithm>
#include <barrier>
#include <latch>
#include <memory>
#include <thread>
#include <vector>

namespace rt = okonomiyaki::runtime;

rt::task<std::size_t> identity(std::size_t i) {
    co_return i;
}

void check_slices(std::size_t budget) {
    rt::scheduler_options options;
    options.spin_limit = 0;
    options.inbox_budget = budget;
    rt::scheduler scheduler{1, options};
    std::latch entered{1}, go{1};
    auto gate = scheduler.submit(0, [&]() -> rt::task<> {
        entered.count_down();
        go.wait();
        co_return;
    });
    entered.wait();
    const auto count = 3 * budget + 1;
    std::size_t next = 0;
    auto results =
        scheduler.submit_external_batch(0, count, [&](std::size_t i) -> rt::task<std::size_t> {
            CHECK(i == next++);
            const auto stats = rt::this_shard::transport();
            CHECK(stats.inbox_admissions == 1 + std::min(count + 1, (1 + i / budget) * budget));
            CHECK(stats.inbox_deferrals == std::min(1 + i / budget, count / budget));
            co_return i;
        });
    auto last = scheduler.submit(0, [&]() -> rt::task<> {
        CHECK(next == count);
        co_return;
    });
    go.count_down();
    gate.get();
    last.get();
    CHECK(results.size() == count);
    for (std::size_t i = 0; i < count; ++i) {
        CHECK(results[i].get() == i);
    }
}

void check_results() {
    rt::scheduler scheduler{2};
    CHECK(scheduler.submit_external_batch(0, 0, identity).empty());
    expect_throw<std::out_of_range>([&] { scheduler.submit_external_batch(2, 1, identity); });
    scheduler
        .submit(0,
                [&]() -> rt::task<> {
                    expect_throw<std::logic_error>(
                        [&] { scheduler.submit_external_batch(1, 2, identity); });
                    co_return;
                })
        .get();

    auto token = std::make_shared<int>(42);
    auto results = scheduler.submit_external_batch(
        1, 8,
        [token, used = false](const std::size_t& i) mutable -> rt::task<std::unique_ptr<int>> {
            CHECK(!used);
            used = true;
            co_await rt::this_shard::yield();
            CHECK(rt::this_shard::id() == 1);
            if (i == 3) {
                throw std::domain_error("job failed");
            }
            co_return std::make_unique<int>(*token + static_cast<int>(i));
        });
    results[1] = {};
    auto shared = results[4].share();
    scheduler.shutdown();
    CHECK(token.use_count() == 1);
    for (std::size_t i = 0; i < results.size(); ++i) {
        if (i == 3) {
            expect_throw<std::domain_error>([&] { (void)results[i].get(); });
        } else if (i == 4) {
            CHECK(*shared.get() == 46);
        } else if (i != 1) {
            CHECK(*results[i].get() == 42 + static_cast<int>(i));
        }
    }
    expect_throw<std::runtime_error>([&] { scheduler.submit_external_batch(0, 2, identity); });
}

// Fail after several jobs have been prepared. No prefix may run or leak.
struct interrupted_factory {
    std::shared_ptr<int> copies;
    std::latch* entered = nullptr;
    std::latch* go = nullptr;

    explicit interrupted_factory(std::shared_ptr<int> count) : copies(std::move(count)) {}
    interrupted_factory(interrupted_factory&&) = default;
    interrupted_factory(const interrupted_factory& other)
        : copies(other.copies), entered(other.entered), go(other.go) {
        if (++*copies == 5) {
            if (!entered) {
                throw std::range_error("copy failed");
            }
            entered->count_down();
            go->wait();
        }
    }
    rt::task<> operator()(std::size_t) {
        CHECK(false);
        co_return;
    }
};

void check_rejection() {
    rt::scheduler scheduler{1};
    auto copies = std::make_shared<int>();
    expect_throw<std::range_error>(
        [&] { scheduler.submit_external_batch(0, 8, interrupted_factory{copies}); });
    CHECK(*copies == 5 && copies.use_count() == 1);
    *copies = 0;
    std::latch entered{1}, go{1};
    std::jthread sender([&] {
        interrupted_factory factory{copies};
        factory.entered = &entered;
        factory.go = &go;
        expect_throw<std::runtime_error>(
            [&] { scheduler.submit_external_batch(0, 8, std::move(factory)); });
    });
    entered.wait();
    scheduler.shutdown();
    go.count_down();
    sender.join();
    CHECK(copies.use_count() == 1);
}

void check_concurrent_batches() {
    constexpr std::size_t producers = 4, batches = 128, size = 17;
    rt::scheduler_options options;
    options.spin_limit = 0;
    options.inbox_budget = 3;
    rt::scheduler scheduler{1, options};
    std::barrier start{producers};
    std::vector<std::jthread> senders;
    std::size_t seen = 0, active = 0;
    for (std::size_t p = 0; p < producers; ++p) {
        senders.emplace_back([&, p] {
            start.arrive_and_wait();
            for (std::size_t b = 0; b < batches; ++b) {
                auto results = scheduler.submit_external_batch(
                    0, size, [&, id = p * batches + b](std::size_t i) -> rt::task<> {
                        if (i == 0) {
                            active = id;
                        }
                        CHECK(active == id && i == seen % size);
                        ++seen;
                        co_return;
                    });
                if (b % 8 == 7) {
                    results.back().get();
                }
            }
        });
    }
    senders.clear();
    scheduler.shutdown();
    CHECK(seen == producers * batches * size);
}

int main() {
    for (std::size_t budget : {1, 3, 16}) {
        check_slices(budget);
    }
    check_results();
    check_rejection();
    check_concurrent_batches();
}
