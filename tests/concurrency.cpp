#include <okonomiyaki/runtime/scheduler.hpp>

#include "check.hpp"

#include <barrier>
#include <thread>
#include <vector>

namespace rt = okonomiyaki::runtime;

void check_remote_submission() {
    rt::scheduler scheduler{2};
    auto result = scheduler.submit(0, [&]() -> rt::task<std::future<std::size_t>> {
        co_return scheduler.submit(1, []() -> rt::task<std::size_t> {
            co_await rt::this_shard::yield();
            co_return rt::this_shard::id();
        });
    });
    CHECK(result.get().get() == 1);
}

void check_inbox_progress() {
    rt::scheduler scheduler{1};
    std::promise<void> running;
    auto started = running.get_future();
    bool done = false; // Both accesses run on shard 0.
    auto busy = scheduler.submit(0, [&]() -> rt::task<void> {
        running.set_value();
        while (!done) {
            co_await rt::this_shard::yield();
        }
    });
    started.get();
    scheduler
        .submit(0,
                [&]() -> rt::task<void> {
                    done = true;
                    co_return;
                })
        .get();
    busy.get();
}

void check_many_producers() {
    constexpr std::size_t shards = 3;
    constexpr std::size_t producers = 4;
    constexpr std::size_t jobs = 1000;
    std::vector<std::future<std::size_t>> results(producers * jobs);
    {
        rt::scheduler scheduler{shards};
        std::barrier start{producers};
        std::vector<std::jthread> senders;
        for (std::size_t p = 0; p < producers; ++p) {
            senders.emplace_back([&, p] {
                start.arrive_and_wait();
                for (auto i = p * jobs; i < (p + 1) * jobs; ++i) {
                    results[i] = scheduler.submit(i % shards, [i]() -> rt::task<std::size_t> {
                        for (std::size_t n = 0; n < i % 5; ++n) {
                            co_await rt::this_shard::yield();
                        }
                        CHECK(rt::this_shard::id() == i % shards);
                        co_return i;
                    });
                }
            });
        }
    } // Senders join first. The scheduler must drain all remaining jobs on destruction.
    for (std::size_t i = 0; i < results.size(); ++i) {
        CHECK(results[i].get() == i);
    }
}

void check_concurrent_shutdown() {
    rt::scheduler scheduler{2};
    std::barrier start{3};
    auto stop = [&] {
        start.arrive_and_wait();
        scheduler.shutdown();
    };
    std::vector<std::future<int>> accepted;
    auto value = []() -> rt::task<int> {
        co_await rt::this_shard::yield();
        co_return 42;
    };
    accepted.push_back(scheduler.submit(0, value));
    std::jthread first{stop};
    std::jthread second{stop};
    start.arrive_and_wait();
    for (int i = 0; i < 1000; ++i) {
        try {
            accepted.push_back(scheduler.submit(i % 2, value));
        } catch (const std::runtime_error&) {
            break;
        }
    }
    for (auto& result : accepted) {
        CHECK(result.get() == 42);
    }
}

int main() {
    check_remote_submission();
    check_inbox_progress();
    check_many_producers();
    check_concurrent_shutdown();
}
