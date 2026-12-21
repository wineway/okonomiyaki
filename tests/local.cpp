#include <okonomiyaki/runtime/scheduler.hpp>

#include "check.hpp"

#include <latch>
#include <memory>
#include <thread>
#include <vector>

namespace rt = okonomiyaki::runtime;

rt::task<int> answer() {
    co_await rt::this_shard::yield();
    co_return 42;
}

rt::task<std::unique_ptr<int>> record(std::vector<int>& trace, std::shared_ptr<int> value) {
    trace.push_back(*value);
    co_await rt::this_shard::yield();
    trace.push_back(*value + 3);
    co_return std::make_unique<int>(*value);
}

rt::task<> check_capture_lifetime(rt::scheduler& scheduler) {
    std::vector<int> trace;
    auto first = scheduler.submit(0, [&]() -> rt::task<> {
        trace.push_back(1);
        co_return;
    });
    auto value = std::make_shared<int>(2);
    std::weak_ptr<int> lifetime = value;
    auto second = scheduler.submit(0, [&trace, value = std::move(value)]() mutable {
        return record(trace, std::move(value));
    });
    // Discard before launch.
    scheduler.submit(0, [&trace] { return record(trace, std::make_shared<int>(3)); });
    CHECK(trace.empty() && !second.is_ready());
    co_await rt::this_shard::yield();
    CHECK(!lifetime.expired());
    trace.push_back(4);
    auto result = co_await std::move(second);
    CHECK(*result == 2 && lifetime.expired());
    CHECK((trace == std::vector{1, 2, 3, 4, 5, 6}));
    co_await std::move(first);
}

rt::task<> check_fifo(rt::scheduler& scheduler) {
    std::vector<int> trace;
    const auto frames = rt::this_shard::frame_stats();
    auto first = scheduler.submit(0, [&] {
        trace.push_back(1); // This is ordinary factory code, outside the coroutine.
        return answer();
    });
    auto second = scheduler.submit(0, [&]() -> rt::task<> {
        trace.push_back(2);
        co_await rt::this_shard::yield();
        trace.push_back(4);
    });
    CHECK(trace.empty());
    CHECK(rt::this_shard::frame_stats().requests == frames.requests);
    co_await rt::this_shard::yield();
    trace.push_back(3);
    const auto result = co_await std::move(first);
    CHECK(result == 42);
    CHECK((trace == std::vector{1, 2, 3, 4}));
    co_await std::move(second);

    auto owned = std::make_shared<int>(41);
    std::weak_ptr<int> capture{owned};
    auto result_future =
        scheduler.submit(0, [data = std::move(owned)]() -> rt::task<std::unique_ptr<int>> {
            co_await rt::this_shard::yield();
            co_return std::make_unique<int>(*data + 1);
        });
    while (!result_future.is_ready()) {
        CHECK(!capture.expired());
        co_await rt::this_shard::yield();
    }
    CHECK(capture.expired());
    auto moved = co_await std::move(result_future);
    CHECK(*moved == 42);
}

struct throwing_move {
    explicit throwing_move(int) {}
    throwing_move(throwing_move&&) { throw std::overflow_error("moving the result"); }
};

rt::task<> check_errors(rt::scheduler& scheduler) {
    auto failure =
        scheduler.submit(0, []() -> rt::task<int> { throw std::range_error("factory"); });
    CHECK(!failure.is_ready());
    try {
        co_await std::move(failure);
        CHECK(false);
    } catch (const std::range_error&) {
    }
    try {
        co_await scheduler.submit(0, []() -> rt::task<> {
            co_await rt::this_shard::yield();
            throw std::domain_error("child");
        });
        CHECK(false);
    } catch (const std::domain_error&) {
    }
    try {
        co_await scheduler.submit(0, []() -> rt::task<throwing_move> { co_return 42; });
        CHECK(false);
    } catch (const std::overflow_error&) {
    }
    auto work = answer();
    auto take = [&work] {
        return std::move(work);
    };
    auto valid = scheduler.submit(0, take);
    auto invalid = scheduler.submit(0, take);
    try {
        co_await std::move(invalid);
        CHECK(false);
    } catch (const std::logic_error&) {
    }
    const auto result = co_await std::move(valid);
    CHECK(result == 42);
}

rt::task<rt::future<int>> start(rt::scheduler& scheduler, rt::future<int> input) {
    co_return scheduler.submit(0, [value = std::move(input)]() mutable -> rt::task<int> {
        const auto result = co_await std::move(value);
        CHECK(rt::this_shard::id() == 0);
        co_return result;
    });
}

void check_escape(bool pooled) {
    rt::future<int> escaped;
    rt::scheduler_options options;
    options.pool_future_states = pooled;
    options.spin_limit = 0;
    {
        rt::scheduler scheduler{2, options};
        rt::promise<int> first;
        std::future<int> standard =
            scheduler.submit(0, [&] { return start(scheduler, first.get_future()); }).get();
        first.set_value(10);
        CHECK(standard.get() == 10);

        rt::promise<int> second;
        auto remote =
            scheduler.submit(0, [&] { return start(scheduler, second.get_future()); }).get();
        auto consumer = scheduler.submit(1, [f = std::move(remote)]() mutable -> rt::task<int> {
            const auto value = co_await std::move(f);
            CHECK(rt::this_shard::id() == 1);
            co_return value;
        });
        scheduler.submit(1, answer).get(); // Ensure the foreign waiter is suspended.
        second.set_value(32);
        CHECK(consumer.get() == 32);

        rt::promise<int> third;
        escaped = scheduler.submit(0, [&] { return start(scheduler, third.get_future()); }).get();
        CHECK(!escaped.is_ready());
        third.set_value(42);
    }
    CHECK(escaped.get() == 42);
}

void check_shutdown(std::size_t stack_bytes) {
    rt::scheduler_options options;
    options.frame_stack_bytes = stack_bytes;
    rt::scheduler scheduler{1, options};
    rt::promise<void> release;
    std::latch waiting{1};
    auto result = scheduler.submit(0, [&]() -> rt::task<int> {
        auto await_release = [&]() -> rt::task<> {
            waiting.count_down();
            co_await release.get_future();
        };
        auto child = [&]() -> rt::task<> {
            co_await await_release().queued();
        };
        co_await scheduler.submit(0, child);
        expect_throw<std::runtime_error>([&] { scheduler.submit(0, answer); });
        co_return 42;
    });
    waiting.wait();
    std::jthread close{[&] { scheduler.shutdown(); }};
    for (;;) {
        try {
            scheduler.submit(0, answer).get();
        } catch (const std::runtime_error&) {
            break;
        }
    }
    release.set_value();
    CHECK(result.get() == 42);
}

void check_turn_budget() {
    rt::scheduler scheduler{1};
    std::latch entered{1}, release{1};
    int turns = 0;
    auto busy = scheduler.submit(0, [&]() -> rt::task<> {
        entered.count_down();
        release.wait();
        for (; turns < 4096; ++turns) {
            co_await rt::this_shard::yield();
        }
    });
    entered.wait();
    auto observer = scheduler.submit(0, [&]() -> rt::task<int> { co_return turns; });
    release.count_down();
    // The external inbox must be polled even if the same task keeps yielding.
    CHECK(observer.get() <= 64);
    busy.get();
    CHECK(turns == 4096);
}

rt::task<unsigned> queued_depth(unsigned depth) {
    if (!depth) {
        co_return 0;
    }
    const auto value = co_await queued_depth(depth - 1).queued();
    co_return value + 1;
}

rt::task<> check_queued(rt::scheduler& scheduler) {
    std::vector<int> trace;
    auto first = scheduler.submit(0, [&]() -> rt::task<> {
        trace.push_back(1);
        co_await rt::this_shard::yield();
        trace.push_back(3);
    });
    const auto before = rt::this_shard::transport();
    auto child = [&]() -> rt::task<std::unique_ptr<int>> {
        trace.push_back(2);
        co_return std::make_unique<int>(42);
    };
    auto work = child();
    auto deferred = std::move(work).queued();
    CHECK(trace.empty());
    auto result = co_await std::move(deferred);
    CHECK(*result == 42);
    CHECK((trace == std::vector{1, 2, 3}));
    co_await std::move(first);
    try {
        co_await std::move(work).queued();
        CHECK(false);
    } catch (const std::logic_error&) {
    }
    auto failure = []() -> rt::task<> {
        co_await rt::this_shard::yield();
        throw std::domain_error("queued failure");
    };
    try {
        co_await failure().queued();
        CHECK(false);
    } catch (const std::domain_error&) {
    }
    const auto layers = co_await queued_depth(512).queued();
    CHECK(layers == 512);
    CHECK(rt::this_shard::transport().future_allocations == before.future_allocations);
}

// A requeued node can still point at its old successor. Removing the tail
// must end the queue, even when that successor has already been dispatched.
void check_last_peer() {
    rt::detail::dispatch_state queue;
    auto& ready = queue.ready;
    rt::detail::ready_node a, b, c;
    queue.remaining = 1;
    CHECK(!queue.defer(a));
    CHECK(queue.remaining == 0 && ready.empty());
    CHECK(queue.defer(a));
    CHECK(ready.pop() == &a);
    queue.remaining = 1;
    ready.push(a);
    ready.push(b);
    CHECK(ready.pop() == &a);
    CHECK(queue.defer(a));
    CHECK(ready.pop() == &b);
    CHECK(ready.pop() == &a);
    CHECK(ready.empty() && !ready.tail);
    ready.push(b);
    CHECK(queue.defer(a));
    CHECK(ready.pop() == &b);
    ready.push(c);
    CHECK(ready.pop() == &a);
    CHECK(ready.pop() == &c);
    CHECK(ready.empty() && !ready.tail);
}

void check_rotation_budget() {
    std::size_t polls = 0;
    rt::scheduler_options options;
    options.make_pollers = [&](std::size_t) {
        std::vector<rt::poller> pollers;
        pollers.emplace_back([&](rt::poll_phase phase) noexcept {
            ++polls;
            return phase == rt::poll_phase::draining ? rt::poll_result::drained
                                                     : rt::poll_result::idle;
        });
        return pollers;
    };
    rt::scheduler scheduler{1, options};
    // Cross the quota both within a round of peers and at its boundary.
    for (std::size_t peers : {1U, 2U, 63U, 64U, 65U, 129U}) {
        scheduler
            .submit(0,
                    [&, peers]() -> rt::task<> {
                        const auto start = polls;
                        std::size_t turns = 0;
                        std::vector<rt::future<void>> tasks;
                        for (std::size_t id = 0; id < peers; ++id) {
                            tasks.push_back(scheduler.submit(0, [&, id]() -> rt::task<> {
                                for (std::size_t round = 0; round < 128; ++round) {
                                    CHECK(turns == round * peers + id);
                                    // The submitting parent consumed the first turn.
                                    CHECK(polls == start + (turns + 1) / 64);
                                    ++turns;
                                    co_await rt::this_shard::yield();
                                }
                            }));
                        }
                        for (auto& task : tasks) {
                            co_await std::move(task);
                        }
                        CHECK(turns == 128 * peers);
                    })
            .get();
    }
}

void check_rotation() {
    rt::scheduler scheduler{1};
    scheduler
        .submit(0,
                [&]() -> rt::task<> {
                    int turn = 0;
                    auto player = [&turn](int id) -> rt::task<> {
                        for (int i = 0; i < 4096; ++i) {
                            CHECK(turn == 2 * i + id);
                            ++turn;
                            co_await rt::this_shard::yield();
                        }
                    };
                    auto first = scheduler.submit(0, [player] { return player(0); });
                    auto second = scheduler.submit(0, [player] { return player(1); });
                    co_await std::move(first);
                    co_await std::move(second);
                    CHECK(turn == 8192);
                    auto quick = scheduler.submit(0, []() -> rt::task<> { co_return; });
                    auto peer = scheduler.submit(0, [&]() -> rt::task<> {
                        ++turn;
                        co_return;
                    });
                    co_await std::move(quick);
                    CHECK(turn == 8193); // An inline completion must not overtake the peer.
                    co_await std::move(peer);
                })
        .get();
}

void check_frame_slots() {
    for (std::size_t limit : {0U, 1U, 2U, 3U}) {
        rt::scheduler_options options;
        options.frames_per_size = limit;
        rt::scheduler scheduler{1, options};
        scheduler
            .submit(0,
                    [limit]() -> rt::task<> {
                        for (int pass = 0; pass < 2; ++pass) {
                            const auto start = rt::this_shard::frame_stats();
                            {
                                auto first = answer();
                                auto second = answer();
                                auto third = answer();
                                CHECK(rt::this_shard::frame_stats().cached == 0);
                            }
                            const auto end = rt::this_shard::frame_stats();
                            CHECK(end.requests - start.requests == 3);
                            CHECK(end.hits - start.hits == (pass == 0 ? 0 : limit));
                            CHECK(end.cached == limit);
                        }
                        co_return;
                    })
            .get();
    }
}

void check_abandoned() {
    rt::scheduler scheduler{1};
    int completed = 0;
    scheduler
        .submit(0,
                [&]() -> rt::task<> {
                    for (int i = 0; i < 4096; ++i) {
                        scheduler.submit(0, [&]() -> rt::task<> {
                            co_await rt::this_shard::yield();
                            ++completed;
                        });
                    }
                    co_return;
                })
        .get();
    scheduler.shutdown();
    CHECK(completed == 4096);
}

// A task resumed manually outside a scheduler must report the invalid yield
// to its caller even though the actual transfer is noexcept.
void check_yield_without_worker() {
    auto work = answer();
    work.await_suspend(std::noop_coroutine()).resume();
    expect_throw<std::logic_error>([&] { (void)work.await_resume(); });
}

int main() {
    check_yield_without_worker();
    {
        rt::scheduler scheduler{1};
        scheduler.submit(0, [&] { return check_capture_lifetime(scheduler); }).get();
        scheduler.submit(0, [&] { return check_fifo(scheduler); }).get();
        scheduler.submit(0, [&] { return check_errors(scheduler); }).get();
        scheduler.submit(0, [&] { return check_queued(scheduler); }).get();
    }
    check_escape(false);
    check_escape(true);
    check_shutdown(0);
    check_shutdown(4096);
    check_turn_budget();
    check_frame_slots();
    check_last_peer();
    check_rotation();
    check_rotation_budget();
    check_abandoned();
}
