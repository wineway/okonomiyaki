#include <okonomiyaki/runtime/scheduler.hpp>

#include "../src/queues.hpp"
#include "check.hpp"

#include <array>
#include <atomic>
#include <chrono>
#include <latch>
#include <thread>
#include <vector>

namespace rt = okonomiyaki::runtime;
using rt::this_shard::transport;

rt::task<rt::transport_stats> snapshot() {
    co_return transport();
}

// Hold the consumer until every batch has been published, including the tail.
// A one-slot ring forces every subsequent batch into the ordered overflow.
void check_batches(bool pooled) {
    rt::scheduler_options options;
    options.ring_capacity = 1;
    options.spin_limit = 0;
    options.batch_size = 8;
    options.pool_remote_tasks = pooled;
    options.pool_future_states = pooled;
    rt::scheduler scheduler{2, options};
    constexpr std::size_t count = 257;
    std::latch entered{1}, release{1};
    auto gate = scheduler.submit(1, [&]() -> rt::task<> {
        entered.count_down();
        release.wait();
        co_return;
    });
    entered.wait();
    std::size_t processed = 0;
    using results = std::vector<rt::future<std::size_t>>;
    auto values = scheduler
                      .submit(0,
                              [&]() -> rt::task<results> {
                                  results pending;
                                  for (std::size_t i = 0; i < count; ++i) {
                                      pending.push_back(scheduler.submit(
                                          1, [&processed, i]() -> rt::task<std::size_t> {
                                              CHECK(rt::this_shard::id() == 1);
                                              CHECK(processed++ == i);
                                              co_return i;
                                          }));
                                  }
                                  co_return pending;
                              })
                      .get();
    const auto sent = scheduler.submit(0, snapshot).get();
    // The target is still blocked. Both the remote ring and the external
    // inbox must survive a single coalesced wakeup when the gate opens.
    auto external = scheduler.submit(1, []() -> rt::task<int> { co_return 42; });
    CHECK(sent.requests == count);
    CHECK(sent.request_batches == 33);
    CHECK(sent.signals == 33);
    CHECK(sent.notifications == 0);
    CHECK(sent.responses == 0);
    if (pooled) {
        CHECK(sent.future_allocations == count);
        CHECK(sent.future_upstream_allocations > 0 && sent.future_upstream_allocations < 10);
        CHECK(sent.task_upstream_allocations > 0 && sent.task_upstream_allocations < 10);
    } else {
        CHECK(sent.future_allocations == 0);
        CHECK(sent.task_upstream_allocations == count);
    }
    release.count_down();
    gate.get();
    CHECK(external.get() == 42);
    values.back().wait();
    const auto replied = scheduler.submit(1, snapshot).get();
    CHECK(replied.responses == count);
    CHECK(replied.response_batches == 33);
    CHECK(replied.signals == 33);
    CHECK(replied.requests == 0);
    scheduler.shutdown();
    CHECK(processed == count);
    // Last references disappear concurrently on non-owning threads after join.
    std::vector<std::jthread> consumers;
    for (std::size_t k = 0; k < 4; ++k) {
        consumers.emplace_back([k, &values] {
            for (std::size_t i = k; i < values.size(); i += 4) {
                CHECK(values[i].get() == i);
            }
        });
    }
}

void check_partial_and_errors() {
    rt::scheduler_options options;
    options.batch_size = 1024;
    options.spin_limit = 0;
    rt::scheduler scheduler{3, options};
    auto result = scheduler.submit(0, [&]() -> rt::task<int> {
        expect_throw<std::out_of_range>([&] { scheduler.submit(3, snapshot); });
        auto bad =
            scheduler.submit(1, []() -> rt::task<int> { throw std::range_error("factory"); });
        auto good = scheduler.submit(2, [value = std::make_unique<int>(42)]() -> rt::task<int> {
            co_await rt::this_shard::yield();
            co_return *value;
        });
        try {
            (void)co_await std::move(bad);
            CHECK(false);
        } catch (const std::range_error&) {
            CHECK(rt::this_shard::id() == 0);
        }
        co_return co_await std::move(good);
    });
    CHECK(result.get() == 42);
    auto sent = scheduler.submit(0, snapshot).get();
    CHECK(sent.requests == 2 && sent.request_batches == 2 && sent.signals == 2);
}

// Fail both before the request can be published and while moving the
// returned value into the separate Future state at the origin.
void check_reply_exceptions() {
    struct bad_factory {
        bad_factory() = default;
        bad_factory(bad_factory&&) { throw std::domain_error("factory move"); }
        rt::task<> operator()() { co_return; }
    };
    struct bad_result {
        bad_result() = default;
        bad_result(bad_result&&) {
            if (rt::this_shard::id() == 0) {
                throw std::range_error("result move");
            }
        }
    };
    rt::scheduler scheduler{2};
    scheduler
        .submit(0,
                [&]() -> rt::task<> {
                    expect_throw<std::domain_error>([&] { scheduler.submit(1, bad_factory{}); });
                    CHECK(transport().requests == 0);
                    try {
                        co_await scheduler.submit(
                            1, []() -> rt::task<bad_result> { co_return bad_result{}; });
                        CHECK(false);
                    } catch (const std::range_error&) {
                        CHECK(rt::this_shard::id() == 0);
                    }
                })
        .get();
}

void check_bidirectional_signal() {
    rt::scheduler scheduler{2};
    std::atomic<bool> executed{};
    scheduler
        .submit(0,
                [&]() -> rt::task<> {
                    co_await scheduler.submit(1, [&]() -> rt::task<> {
                        // This request and the response to our caller go to the same peer.
                        scheduler.submit(0, [&]() -> rt::task<> {
                            executed = true;
                            co_return;
                        });
                        co_return;
                    });
                })
        .get();
    const auto stats = scheduler.submit(1, snapshot).get();
    CHECK(stats.request_batches == 1 && stats.response_batches == 1);
    CHECK(stats.signals == 1);
    scheduler.shutdown();
    CHECK(executed);
}

void check_escaped_waiter(std::size_t target, bool timeout) {
    rt::scheduler scheduler{3};
    rt::promise<int> release;
    auto remote = scheduler
                      .submit(0,
                              [&]() -> rt::task<rt::future<int>> {
                                  co_return scheduler.submit(1, [&]() -> rt::task<int> {
                                      co_return co_await release.get_future();
                                  });
                              })
                      .get();
    if (timeout) {
        CHECK(remote.wait_for(std::chrono::milliseconds{1}) == std::future_status::timeout);
    }
    auto result =
        scheduler.submit(target, [target, value = std::move(remote)]() mutable -> rt::task<int> {
            int answer = co_await std::move(value);
            CHECK(rt::this_shard::id() == target);
            co_return answer;
        });
    scheduler.submit(target, snapshot).get();
    release.set_value(42);
    CHECK(result.get() == 42);
    CHECK(scheduler.submit(0, snapshot).get().remote_resumptions == (target ? 1U : 0U));
}

void check_shutdown_in_flight() {
    rt::scheduler scheduler{2};
    rt::promise<void> release;
    std::latch entered{1};
    std::atomic<unsigned> finished{};
    // No consumer keeps the origin alive. The outstanding reply must do so.
    scheduler
        .submit(0,
                [&]() -> rt::task<> {
                    scheduler.submit(1, [&]() -> rt::task<> {
                        entered.count_down();
                        co_await release.get_future();
                        ++finished;
                    });
                    co_return;
                })
        .get();
    entered.wait();
    std::jthread stop{[&] { scheduler.shutdown(); }};
    for (;;) {
        try {
            scheduler.submit(0, snapshot).get();
        } catch (const std::runtime_error&) {
            break;
        }
    }
    CHECK(finished == 0);
    release.set_value();
    stop.join();
    CHECK(finished == 1);
}

struct alignas(128) large {
    std::array<int, 512> payload{};
};

void check_pool_lifetime() {
    auto escaped = [] {
        rt::scheduler scheduler{1};
        return scheduler
            .submit(0, []() -> rt::task<rt::promise<large>> { co_return rt::promise<large>{}; })
            .get();
    }();
    auto result = escaped.get_future();
    escaped.set_value(large{{42}});
    CHECK(result.get().payload.front() == 42);

    rt::scheduler scheduler{2};
    // Return states to another live worker, then allocate again on their owner.
    for (int n = 0; n < 8; ++n) {
        auto states = scheduler
                          .submit(0,
                                  []() -> rt::task<std::vector<rt::future<int>>> {
                                      std::vector<rt::future<int>> futures;
                                      for (int i = 0; i < 512; ++i) {
                                          rt::promise<int> promise;
                                          futures.push_back(promise.get_future());
                                          promise.set_value(i);
                                      }
                                      co_return futures;
                                  })
                          .get();
        scheduler
            .submit(1,
                    [states = std::move(states)]() mutable -> rt::task<> {
                        int i = 0;
                        for (auto& f : states) {
                            CHECK(f.get() == i++);
                        }
                        co_return;
                    })
            .get();
    }
    const auto stats = scheduler.submit(0, snapshot).get();
    const auto source = scheduler.submit(1, snapshot).get();
    CHECK(source.remote_frees == 4096);
    CHECK(source.free_batches == 512);
    CHECK(stats.future_allocations == 4096);
    CHECK(stats.future_upstream_allocations < 16);
}

void check_pool_identity() {
    auto escaped = [] {
        rt::scheduler first{2};
        return first
            .submit(0,
                    []() -> rt::task<rt::future<int>> {
                        rt::promise<int> source;
                        auto f = source.get_future();
                        source.set_value(42);
                        co_return f;
                    })
            .get();
    }();
    // A new scheduler can have the same shard numbers or even the same
    // address as a destroyed one. The old block must go back to the old pool.
    rt::scheduler second{2};
    second
        .submit(1,
                [value = std::move(escaped)]() mutable -> rt::task<> {
                    CHECK(value.get() == 42);
                    CHECK(transport().remote_frees == 0);
                    co_return;
                })
        .get();
}

void check_local_isolation() {
    rt::scheduler scheduler{4};
    std::array<rt::future<void>, 4> runs;
    for (std::size_t i = 0; i < runs.size(); ++i) {
        runs[i] = scheduler.submit(i, [&, i]() -> rt::task<> {
            for (int j = 0; j < 1024; ++j) {
                auto peer =
                    scheduler.submit(i, []() -> rt::task<> { co_await rt::this_shard::yield(); });
                co_await rt::this_shard::yield();
                co_await std::move(peer);
                CHECK(rt::this_shard::id() == i);
            }
            const auto stats = transport();
            CHECK(stats.requests == 0 && stats.responses == 0 && stats.signals == 0);
            CHECK(stats.remote_resumptions == 0 && stats.remote_frees == 0);
        });
    }
    for (auto& run : runs) {
        run.get();
    }
}

// Leave one slot for the second poll, then refill the ring and spill again
// while the consumer is still reversing the older detached list.
void check_sliced_fifo() {
    rt::detail::spsc_channel link;
    link.initialize(17);
    rt::detail::message_queue ready;
    std::vector<rt::detail::message> entries(17 + 1025 + 18);
    std::size_t sent = 0, received = 0;
    auto send = [&](std::size_t n) {
        while (n--) {
            auto* item = &entries[sent++];
            link.publish({item, item});
        }
    };
    auto consume = [&] {
        while (!ready.empty()) {
            CHECK(received < sent);
            CHECK(ready.pop() == &entries[received++]);
        }
    };
    send(17 + 1025);
    CHECK(link.drain<true>(ready));
    consume();
    CHECK(received == 16);
    CHECK(link.drain<true>(ready));
    consume();
    CHECK(received == 17);
    send(18);
    CHECK(link.drain<true>(ready));
    CHECK(ready.empty());
    while (link.drain<true>(ready)) {
        consume();
    }
    consume();
    CHECK(received == entries.size());
}

// Alternate ring reuse and spill under a concurrent consumer. Every batch has
// several different sizes and all links remain owned by exactly one side.
template <bool Polling>
void check_spill_races() {
    constexpr std::size_t count = 65536;
    for (std::size_t capacity : {1U, 2U, 7U}) {
        rt::detail::spsc_channel link;
        link.initialize(capacity);
        std::vector<rt::detail::message> entries(count);
        std::atomic<std::size_t> received{};
        std::latch started{1};
        std::jthread producer([&] {
            started.count_down();
            for (std::size_t i = 0; i < count;) {
                rt::detail::message_queue batch;
                auto n = 1 + i % 11;
                while (n-- && i < count) {
                    entries[i].origin = i;
                    batch.push(entries[i++]);
                }
                link.publish(batch);
                if (i % 101 < 4) {
                    while (received.load() != i) {
                        std::this_thread::yield();
                    }
                }
            }
        });
        started.wait();
        rt::detail::message_queue ready;
        std::size_t next = 0;
        while (next < count) {
            link.drain<Polling>(ready);
            if (ready.empty()) {
                std::this_thread::yield();
                continue;
            }
            while (!ready.empty()) {
                auto* item = ready.pop();
                CHECK(next < count);
                CHECK(item == &entries[next]);
                CHECK(item->origin == next++);
            }
            received.store(next);
        }
        producer.join();
        CHECK(!link.drain<Polling>(ready));
        CHECK(ready.empty());
    }
}

// Register all waiters first, then hold the consumer until a full and a
// partial batch have accumulated. No remote request or reply is involved.
void check_resumptions(std::size_t capacity, bool polling = false) {
    rt::scheduler_options options;
    options.ring_capacity = capacity;
    options.spin_limit = 0;
    options.batch_size = 8;
    if (polling) {
        options.make_pollers = [](std::size_t) {
            std::vector<rt::poller> list;
            list.emplace_back([](rt::poll_phase phase) noexcept {
                return phase == rt::poll_phase::draining ? rt::poll_result::drained
                                                         : rt::poll_result::idle;
            });
            return list;
        };
    }
    rt::scheduler scheduler{2, options};
    const std::size_t count = polling ? 1025 : 257;
    std::vector<rt::promise<std::size_t>> sources(count);
    std::vector<rt::future<void>> waiters;
    std::size_t next = 0;
    for (auto& source : sources) {
        waiters.push_back(
            scheduler.submit(0, [&, value = source.get_future()]() mutable -> rt::task<> {
                const auto result = co_await std::move(value);
                CHECK(rt::this_shard::id() == 0);
                CHECK(result == next++);
            }));
    }
    std::latch entered{1}, release{1};
    auto gate = scheduler.submit(0, [&]() -> rt::task<> {
        entered.count_down();
        release.wait();
        co_return;
    });
    entered.wait();
    scheduler
        .submit(1,
                [&]() -> rt::task<> {
                    for (std::size_t i = 0; i < count; ++i) {
                        sources[i].set_value(i);
                    }
                    co_return;
                })
        .get();
    const auto sent = scheduler.submit(1, snapshot).get();
    CHECK(sent.requests == 0 && sent.responses == 0);
    CHECK(sent.remote_resumptions == (capacity ? count : 0));
    CHECK(sent.resumption_batches == (capacity ? (count + 7) / 8 : 0));
    CHECK(sent.signals == sent.resumption_batches);
    release.count_down();
    gate.get();
    for (auto& waiter : waiters) {
        waiter.get();
    }
    CHECK(next == count);
    CHECK(scheduler.submit(0, snapshot).get().remote_deferrals == (polling ? 2U : 0U));
}

void check_resumption_during_shutdown() {
    rt::scheduler_options options;
    options.spin_limit = 0;
    rt::scheduler scheduler{2, options};
    rt::promise<int> remote;
    rt::promise<void> trigger;
    auto result =
        scheduler.submit(0, [&]() -> rt::task<int> { co_return co_await remote.get_future(); });
    scheduler.submit(0, snapshot).get();
    auto producer = scheduler.submit(1, [&]() -> rt::task<> {
        co_await trigger.get_future();
        remote.set_value(42);
    });
    scheduler.submit(1, snapshot).get();
    std::jthread closer([&] { scheduler.shutdown(); });
    for (;;) {
        try {
            scheduler.submit(0, snapshot).get();
        } catch (const std::runtime_error&) {
            break;
        }
    }
    trigger.set_value();
    closer.join();
    producer.get();
    CHECK(result.get() == 42);
}

int main() {
    check_pool_identity();
    check_local_isolation();
    check_sliced_fifo();
    check_spill_races<false>();
    check_spill_races<true>();
    check_resumptions(1);
    check_resumptions(0);
    check_resumptions(1, true);
    check_resumption_during_shutdown();
    expect_throw<std::logic_error>([] { (void)transport(); });
    rt::scheduler_options options;
    options.batch_size = 0;
    expect_throw<std::invalid_argument>([&] { rt::scheduler invalid{2, options}; });
    check_batches(true);
    check_batches(false);
    check_partial_and_errors();
    check_reply_exceptions();
    check_bidirectional_signal();
    check_escaped_waiter(2, false);
    check_escaped_waiter(2, true);
    check_escaped_waiter(0, true);
    check_shutdown_in_flight();
    check_pool_lifetime();
}
