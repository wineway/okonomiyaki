#include <okonomiyaki/runtime/scheduler.hpp>

#include "check.hpp"

#include <array>
#include <atomic>
#include <latch>
#include <limits>
#include <memory>
#include <string_view>
#include <thread>
#include <vector>

namespace rt = okonomiyaki::runtime;
using rt::poll_phase;
using rt::poll_result;
using pollers = std::vector<rt::poller>;

struct resource {
    std::size_t shard = rt::this_shard::id();
    std::thread::id owner = std::this_thread::get_id();
    std::pmr::memory_resource* pool = rt::this_shard::resource();
    void* block = pool->allocate(32);
    bool& destroyed;

    explicit resource(bool& flag) : destroyed(flag) {}
    ~resource() {
        CHECK(shard == rt::this_shard::id());
        CHECK(owner == std::this_thread::get_id());
        CHECK(pool == rt::this_shard::resource());
        pool->deallocate(block, 32);
        CHECK(!destroyed);
        destroyed = true;
    }
};

void check_startup() {
    for (bool fail : {true, false}) {
        std::array<bool, 2> destroyed{};
        std::atomic<unsigned> initialized = 0;
        rt::scheduler_options options;
        options.make_pollers = [&](std::size_t id) {
            CHECK(rt::this_shard::id() == id);
            pollers list;
            list.emplace_back(
                [&, owned = std::make_unique<resource>(destroyed[id])](poll_phase phase) noexcept {
                    CHECK(!fail && initialized == 2);
                    CHECK(owned->shard == rt::this_shard::id());
                    return phase == poll_phase::draining ? poll_result::drained : poll_result::idle;
                });
            ++initialized;
            if (fail && id == 1) {
                throw std::runtime_error("backend initialization failed");
            }
            return list;
        };
        if (fail) {
            expect_throw<std::runtime_error>([&] { rt::scheduler scheduler{2, options}; });
        } else {
            rt::scheduler scheduler{2, options};
            scheduler.shutdown();
            scheduler.shutdown();
        }
        CHECK(initialized == 2 && destroyed[0] && destroyed[1]);
    }
    rt::scheduler_options options;
    options.make_pollers = [](std::size_t) {
        return pollers(1);
    };
    expect_throw<std::invalid_argument>([&] { rt::scheduler scheduler{1, options}; });
}

// No producer posts another wakeup after the coroutine suspends. idle
// must keep making progress even with adaptive spinning disabled.
void check_idle() {
    rt::promise<int> completion;
    int remaining = 0;
    bool resumed = false;
    rt::scheduler_options options;
    options.spin_limit = 0;
    options.make_pollers = [&](std::size_t) {
        pollers list;
        list.emplace_back([&](poll_phase phase) noexcept {
            if (phase == poll_phase::draining) {
                return poll_result::drained;
            }
            if (remaining > 0 && --remaining == 0) {
                completion.set_value(42);
                CHECK(!resumed); // Completion only enqueues the continuation.
                return poll_result::busy;
            }
            return poll_result::idle;
        });
        return list;
    };
    rt::scheduler scheduler{1, options};
    auto result = scheduler.submit(0, [&]() -> rt::task<int> {
        remaining = 128;
        auto value = co_await completion.get_future();
        resumed = true;
        co_return value;
    });
    CHECK(result.get() == 42);
}

void check_fairness() {
    std::size_t first = 0, second = 0;
    std::vector<int> order;
    std::array<rt::promise<void>, 2> events;
    bool waiting = false;
    rt::scheduler_options options;
    options.make_pollers = [&](std::size_t) {
        pollers list;
        list.emplace_back([&](poll_phase phase) noexcept {
            if (phase == poll_phase::draining) {
                return poll_result::drained;
            }
            CHECK(first == second);
            ++first;
            return poll_result::busy;
        });
        list.emplace_back([&](poll_phase phase) noexcept {
            if (phase == poll_phase::draining) {
                return poll_result::drained;
            }
            ++second;
            CHECK(first == second);
            if (std::exchange(waiting, false)) {
                events[1].set_value();
                events[0].set_value();
            }
            return poll_result::busy;
        });
        return list;
    };
    rt::scheduler scheduler{1, options};
    auto result = scheduler.submit(0, [&]() -> rt::task<> {
        const auto before = first;
        for (int i = 0; i < 4096; ++i) {
            co_await rt::this_shard::yield();
        }
        CHECK(first - before == 64);
        const auto round = first;
        for (int i = 0; i < 2; ++i) {
            scheduler.submit(0, [&, i]() -> rt::task<> {
                co_await events[i].get_future();
                order.push_back(i);
            });
        }
        waiting = true;
        while (order.size() < 2) {
            co_await rt::this_shard::yield();
        }
        CHECK(first == round + 1);
        CHECK(order[0] == 1 && order[1] == 0);
    });
    result.get();
}

// Shard 1 is allowed to park. Its suspended waiter is the only work
// produced by shard 0, well below the SPSC batch publication threshold.
void check_remote(bool during_shutdown) {
    rt::promise<int> completion;
    std::atomic<bool> armed = false;
    bool finished = false;
    unsigned early = 0, late = 0;
    bool destroyed = false;
    rt::scheduler_options options;
    options.spin_limit = 0;
    options.batch_size = 64;
    options.make_pollers = [&](std::size_t id) {
        pollers list;
        if (id == 0) {
            list.emplace_back(
                [&, owned = std::make_unique<resource>(destroyed)](poll_phase phase) noexcept {
                    if (phase == poll_phase::draining) {
                        ++early;
                        return poll_result::drained;
                    }
                    return poll_result::idle;
                });
            list.emplace_back([&](poll_phase phase) noexcept {
                CHECK(!destroyed);
                if (phase == poll_phase::draining && ++late < 8) {
                    return poll_result::idle;
                }
                if (!finished && armed.load() &&
                    (phase == poll_phase::draining) == during_shutdown) {
                    completion.set_value(123);
                    finished = true;
                    CHECK(rt::this_shard::transport().remote_resumptions == 1);
                    CHECK(rt::this_shard::transport().resumption_batches == 0);
                }
                return phase == poll_phase::draining ? poll_result::drained : poll_result::idle;
            });
        }
        return list;
    };
    rt::scheduler scheduler{2, options};
    auto result = scheduler.submit(1, [&]() -> rt::task<int> {
        auto value = co_await completion.get_future();
        CHECK(rt::this_shard::id() == 1);
        co_return value;
    });
    // FIFO guarantees the waiter has subscribed before the event is armed.
    scheduler.submit(1, []() -> rt::task<> { co_return; }).get();
    armed.store(true);
    if (during_shutdown) {
        scheduler.shutdown();
    }
    CHECK(result.get() == 123);
    scheduler.shutdown();
    CHECK(finished && destroyed && early == 1 && late == 8);
}

// Coalesce every notification behind a gate. After one slot the receiver
// has to reverse the spill over multiple polls without another signal.
// Senders 1 and (bits - 2) share a bit. The group for (bits - 3) starts
// at the receiver itself, which must be skipped without losing its peer.
void check_backlog(bool shutdown) {
    constexpr std::size_t bits = std::numeric_limits<unsigned>::digits;
    constexpr std::size_t count = 2049;
    const std::vector<std::size_t> senders =
        shutdown ? std::vector<std::size_t>{1}
                 : std::vector<std::size_t>{1, bits - 4, bits - 3, bits - 2};
    std::vector<std::size_t> seen(senders.size());
    std::latch entered{1}, release{1}, stopping{1};
    std::latch finished(static_cast<std::ptrdiff_t>(senders.size()));
    bool armed = false, checked = false;
    rt::scheduler_options options;
    options.ring_capacity = options.batch_size = 1;
    options.memory_per_shard = 1024 * 1024;
    options.spin_limit = 0;
    options.make_pollers = [&](std::size_t id) {
        pollers list;
        if (id == 0) {
            list.emplace_back([&](poll_phase phase) noexcept {
                if (armed && !checked) {
                    CHECK((phase == poll_phase::draining) == shutdown);
                    CHECK(rt::this_shard::transport().remote_deferrals == 1);
                    for (auto n : seen) {
                        CHECK(n == 1);
                    }
                    checked = true;
                }
                return phase == poll_phase::draining ? poll_result::drained : poll_result::idle;
            });
        } else if (shutdown && id == 1) {
            list.emplace_back([&](poll_phase phase) noexcept {
                if (phase == poll_phase::draining) {
                    stopping.count_down();
                    return poll_result::drained;
                }
                return poll_result::idle;
            });
        }
        return list;
    };
    rt::scheduler scheduler{shutdown ? 2 : bits, options};
    auto gate = scheduler.submit(0, [&]() -> rt::task<> {
        entered.count_down();
        release.wait();
        armed = true;
        co_return;
    });
    entered.wait();
    for (std::size_t i = 0; i < senders.size(); ++i) {
        scheduler
            .submit(senders[i],
                    [&, i]() -> rt::task<> {
                        for (std::size_t n = 0; n < count; ++n) {
                            scheduler.submit(0, [&, i, n]() -> rt::task<> {
                                CHECK(seen[i]++ == n);
                                if (seen[i] == count) {
                                    finished.count_down();
                                }
                                co_return;
                            });
                        }
                        co_return;
                    })
            .get();
    }
    if (shutdown) {
        // Shutdown signals shard 0 before shard 1. The first draining pass
        // retires the poller while the receiver owns an incomplete snapshot.
        std::jthread closer([&] { scheduler.shutdown(); });
        stopping.wait();
        release.count_down();
    } else {
        release.count_down();
        finished.wait();
        auto deferrals = scheduler.submit(0, []() -> rt::task<std::size_t> {
            co_return rt::this_shard::transport().remote_deferrals;
        });
        CHECK(deferrals.get() == 3); // Four slices, with no extra empty poll.
        scheduler.shutdown();
    }
    gate.get();
    CHECK(checked && finished.try_wait());
}

// Only the first poller submits a request. During shutdown the second
// poller fails its I/O and drains before the remote task can send its
// reply. Both workers must keep running until the first receives it.
void check_drain_dependency() {
    rt::scheduler* sender = nullptr;
    rt::future<int> response;
    rt::promise<int> io;
    const auto failure = std::make_exception_ptr(std::runtime_error("canceled I/O"));
    std::latch started{1};
    bool received = false;
    auto remote = [&]() -> rt::task<int> {
        started.count_down();
        try {
            co_return co_await io.get_future();
        } catch (const std::runtime_error& error) {
            CHECK(std::string_view{error.what()} == "canceled I/O");
        }
        for (unsigned i = 0; i < 128; ++i) {
            co_await rt::this_shard::yield();
        }
        co_return 42;
    };
    rt::scheduler_options options;
    options.spin_limit = 0;
    options.make_pollers = [&](std::size_t id) {
        pollers list;
        if (id == 0) {
            list.emplace_back([&](poll_phase phase) noexcept {
                if (phase == poll_phase::running) {
                    if (sender && !response.valid()) {
                        response = sender->submit(1, remote);
                        return poll_result::busy;
                    }
                    return poll_result::idle;
                }
                if (!response.is_ready()) {
                    return poll_result::idle;
                }
                CHECK(response.get() == 42);
                received = true;
                return poll_result::drained;
            });
        } else {
            list.emplace_back([&](poll_phase phase) noexcept {
                if (phase == poll_phase::draining) {
                    io.set_exception(failure);
                    return poll_result::drained;
                }
                return poll_result::idle;
            });
        }
        return list;
    };
    rt::scheduler scheduler{2, options};
    scheduler
        .submit(0,
                [&]() -> rt::task<> {
                    sender = &scheduler;
                    co_return;
                })
        .get();
    started.wait();
    scheduler.shutdown();
    CHECK(received);
}

int main() {
    check_startup();
    check_idle();
    check_fairness();
    check_remote(false);
    check_remote(true);
    check_backlog(false);
    check_backlog(true);
    check_drain_dependency();
}
