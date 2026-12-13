#include "../src/queues.hpp"
#include "check.hpp"

#include <array>
#include <atomic>
#include <barrier>
#include <latch>
#include <memory>
#include <thread>
#include <vector>

namespace rt = okonomiyaki::runtime;

// The scheduler may reject a job after it has constructed both owners.
// Stop it during the move into the job, after the initial accepting check.
void check_late_rejection() {
    struct factory {
        std::latch& entered;
        std::latch& resume;
        std::shared_ptr<int> token;

        factory(std::latch& a, std::latch& b, std::shared_ptr<int> t)
            : entered(a), resume(b), token(std::move(t)) {}
        factory(factory&& other) noexcept
            : entered(other.entered), resume(other.resume), token(std::move(other.token)) {
            entered.count_down();
            resume.wait();
        }
        rt::task<> operator()() {
            CHECK(false);
            co_return;
        }
    };

    rt::scheduler scheduler{1};
    auto token = std::make_shared<int>();
    std::latch entered{1}, resume{1};
    std::jthread producer([&] {
        expect_throw<std::runtime_error>(
            [&] { scheduler.submit(0, factory{entered, resume, token}); });
    });
    entered.wait();
    scheduler.shutdown();
    resume.count_down();
    producer.join();
    CHECK(token.use_count() == 1);
}

// Pause producers after reservation. A later producer may finish first.
// The consumer must not spin, skip the gap, or close with a link outstanding.
void check_unfinished_links() {
    rt::detail::inbox_queue inbox;
    rt::detail::ready_node a, b, c, d;
    rt::detail::ready_node* head = nullptr;
    rt::detail::ready_queue ready;
    std::atomic<bool> accepting{true};
    auto* first = inbox.reserve(a, accepting, false);
    auto* second = inbox.reserve(b, accepting, false);
    auto* third = inbox.reserve(c, accepting, false);
    CHECK(!inbox.publish(third, c));
    CHECK(inbox.drain(head, ready, 3) == 0);
    CHECK(!inbox.try_close());
    CHECK(inbox.publish(first, a));
    CHECK(inbox.drain(head, ready, 3) == 0);
    CHECK(inbox.drain(head, ready, 3) == 0); // Stale signal.
    accepting = false;
    expect_throw<std::runtime_error>([&] { inbox.reserve(d, accepting, false); });
    auto* waiter = inbox.reserve(d, accepting, true);
    CHECK(inbox.publish(second, b)); // Registered for a wakeup at a.
    CHECK(inbox.drain(head, ready, 3) == 2);
    CHECK(ready.pop() == &a);
    CHECK(ready.pop() == &b);
    CHECK(!inbox.try_close());
    CHECK(inbox.publish(waiter, d));
    CHECK(inbox.drain(head, ready, 1) == 1);
    CHECK(inbox.drain(head, ready, 1) == 1);
    CHECK(ready.pop() == &c);
    CHECK(ready.pop() == &d);
    CHECK(ready.empty() && !head);
    CHECK(inbox.try_close());
    accepting = true; // A submitter with a stale snapshot still cannot enter.
    expect_throw<std::runtime_error>([&] { inbox.reserve(a, accepting, false); });
}

void check_producer_order() {
    constexpr std::size_t senders = 6, count = 2048;
    rt::scheduler_options options;
    options.spin_limit = 0;
    options.inbox_budget = 3;
    rt::scheduler scheduler{1, options};
    std::array<std::size_t, senders> next{};
    std::barrier start{senders};
    std::vector<std::jthread> producers;
    for (std::size_t p = 0; p < senders; ++p) {
        producers.emplace_back([&, p] {
            start.arrive_and_wait();
            for (std::size_t i = 0; i < count; ++i) {
                auto result = scheduler.submit(0, [&, p, i]() -> rt::task<> {
                    CHECK(next[p]++ == i);
                    co_return;
                });
                if (i % 32 == 31) {
                    result.get(); // Every producer eventually waits without another signal.
                }
            }
        });
    }
    producers.clear();
    scheduler.shutdown();
    for (auto n : next) {
        CHECK(n == count);
    }
}

void check_late_resumptions() {
    constexpr std::size_t senders = 4, count = 1024;
    rt::scheduler_options options;
    options.spin_limit = 0;
    options.inbox_budget = 1;
    auto scheduler = std::make_unique<rt::scheduler>(1, options);
    std::vector<rt::promise<std::size_t>> sources(count);
    std::vector<rt::future<std::size_t>> results;
    for (auto& source : sources) {
        results.push_back(
            scheduler->submit(0, [f = source.get_future()]() mutable -> rt::task<std::size_t> {
                co_return co_await std::move(f);
            }));
    }
    scheduler->submit(0, []() -> rt::task<> { co_return; }).get();
    std::barrier start{senders + 1};
    std::vector<std::jthread> producers;
    for (std::size_t p = 0; p < senders; ++p) {
        producers.emplace_back([&, p] {
            start.arrive_and_wait();
            for (std::size_t i = p; i < count; i += senders) {
                sources[i].set_value(i);
            }
        });
    }
    start.arrive_and_wait();
    scheduler.reset(); // No producer owns the scheduler. It must wait for the final wakeup.
    for (std::size_t i = 0; i < count; ++i) {
        CHECK(results[i].get() == i);
    }
}

void check_retired_pool() {
    struct alignas(64) large {
        std::size_t value;
        std::array<std::byte, 1024> data{};
    };
    constexpr std::size_t senders = 4, count = 1024;
    std::vector<rt::future<large>> values;
    {
        rt::scheduler scheduler{1};
        scheduler
            .submit(0,
                    [&]() -> rt::task<> {
                        for (std::size_t i = 0; i < count; ++i) {
                            rt::promise<large> source;
                            values.push_back(source.get_future());
                            source.set_value(large{i});
                        }
                        co_return;
                    })
            .get();
    }
    // These blocks need an actual upstream deallocation. Race the final
    // handoff with no outstanding Future held back to keep the pool alive.
    std::barrier start{senders};
    std::vector<std::jthread> consumers;
    for (std::size_t p = 0; p < senders; ++p) {
        consumers.emplace_back([&, p] {
            start.arrive_and_wait();
            for (std::size_t i = p; i < count; i += senders) {
                CHECK(values[i].get().value == i);
            }
        });
    }
}

int main() {
    check_late_rejection();
    check_unfinished_links();
    check_producer_order();
    check_late_resumptions();
    check_retired_pool();
}
