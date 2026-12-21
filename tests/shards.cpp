#include <okonomiyaki/runtime/scheduler.hpp>

#include "check.hpp"

#include <array>
#include <cerrno>
#include <filesystem>
#include <latch>
#include <limits>
#include <vector>
#ifdef __linux__
#include <linux/mempolicy.h>
#include <sched.h>
#include <sys/syscall.h>
#include <unistd.h>
#endif

namespace rt = okonomiyaki::runtime;

void check_overflow() {
    rt::scheduler_options options;
    options.ring_capacity = 2;
    rt::scheduler scheduler{2, options};
    std::latch entered{1}, release{1};
    auto gate = scheduler.submit(1, [&]() -> rt::task<void> {
        entered.count_down();
        release.wait();
        co_return;
    });
    entered.wait();
    std::vector<int> trace;
    auto send = scheduler.submit(0, [&]() -> rt::task<void> {
        for (int i = 0; i < 4096; ++i) {
            scheduler.submit(1, [i, &trace]() -> rt::task<void> {
                trace.push_back(i);
                co_return;
            });
        }
        co_return;
    });
    send.get();
    release.count_down();
    gate.get();
    scheduler.shutdown();
    CHECK(trace.size() == 4096);
    for (int i = 0; i < 4096; ++i) {
        CHECK(trace[i] == i);
    }
}

void check_exchange(std::size_t capacity, std::size_t spins) {
    rt::scheduler_options options;
    options.ring_capacity = capacity;
    options.spin_limit = spins;
    rt::scheduler scheduler{4, options};
    std::vector<rt::future<void>> results;
    for (std::size_t from = 0; from < 4; ++from) {
        results.push_back(scheduler.submit(from, [&, from]() -> rt::task<void> {
            for (std::size_t batch = 0; batch < 100; ++batch) {
                std::vector<rt::future<std::size_t>> values;
                for (std::size_t i = 0; i < 32; ++i) {
                    const auto to = (i + from + 1) % 4;
                    values.push_back(scheduler.submit(to, [i, to]() -> rt::task<std::size_t> {
                        CHECK(rt::this_shard::id() == to);
                        co_await rt::this_shard::yield();
                        co_return i;
                    }));
                }
                for (std::size_t i = 0; i < values.size(); ++i) {
                    const auto value = co_await std::move(values[i]);
                    CHECK(value == i);
                    CHECK(rt::this_shard::id() == from);
                }
            }
        }));
    }
    for (auto& result : results) {
        result.get();
    }
}

void check_close_during_send() {
    rt::scheduler scheduler{2};
    std::latch started{2};
    std::array<rt::future<std::size_t>, 2> senders;
    std::array<std::size_t, 2> received{};
    for (std::size_t from = 0; from < 2; ++from) {
        senders[from] = scheduler.submit(from, [&, from]() -> rt::task<std::size_t> {
            std::size_t sent = 0;
            while (sent < 4096) {
                try {
                    scheduler.submit(1 - from, [&, from]() -> rt::task<void> {
                        ++received[from];
                        co_return;
                    });
                } catch (const std::runtime_error&) {
                    break;
                }
                if (++sent == 1) {
                    started.count_down();
                }
            }
            co_return sent;
        });
    }
    started.wait();
    scheduler.shutdown();
    for (std::size_t i = 0; i < 2; ++i) {
        CHECK(received[i] == senders[i].get());
    }
}

rt::task<int> child(int i) {
    co_await rt::this_shard::yield();
    co_return i;
}

struct alignas(128) aligned_value {
    int value;
};

void check_aligned_frames() {
    rt::scheduler scheduler{2};
    for (int i = 0; i < 100; ++i) {
        auto result = scheduler.submit(0, [&scheduler]() -> rt::task<aligned_value> {
            auto future = scheduler.submit(1, []() -> rt::task<aligned_value> {
                co_await rt::this_shard::yield();
                co_return aligned_value{42};
            });
            co_return co_await std::move(future);
        });
        CHECK(result.get().value == 42);
    }
}

void check_frames() {
    auto work = []() -> rt::task<rt::frame_pool_stats> {
        for (int i = 0; i < 100; ++i) {
            const auto result = co_await child(i);
            CHECK(result == i);
        }
        co_return rt::this_shard::frame_stats();
    };
    rt::scheduler_options options;
    options.frames_per_size = 0;
    rt::scheduler uncached{1, options};
    CHECK(uncached.submit(0, work).get().hits == 0);
    {
        rt::scheduler cached{1};
        const auto stats = cached.submit(0, work).get();
        CHECK(stats.hits >= 99);
        CHECK(stats.cached >= 1);
    }
    // The allocating worker can disappear before a lazy frame runs elsewhere.
    auto escaped = [] {
        rt::scheduler original{1};
        return original.submit(0, []() -> rt::task<rt::task<int>> { co_return child(7); }).get();
    }();
    CHECK(uncached.submit(0, [&]() -> rt::task<int> { co_return co_await std::move(escaped); })
              .get() == 7);
}

void check_placement() {
    rt::scheduler_options options;
    options.cpus = {0};
    expect_throw<std::invalid_argument>([&] { rt::scheduler invalid{2, options}; });
    options.cpus.clear();
    options.prefer_numa_memory = true;
    expect_throw<std::invalid_argument>([&] { rt::scheduler invalid{1, options}; });
#ifdef __linux__
    options.prefer_numa_memory = false;
    const auto cpu = static_cast<unsigned>(sched_getcpu());
    options.cpus = {cpu, std::numeric_limits<unsigned>::max()};
    expect_throw<std::invalid_argument>([&] { rt::scheduler invalid{2, options}; });
    options.cpus = {cpu};
    const auto path = "/sys/devices/system/cpu/cpu" + std::to_string(cpu);
    if (std::filesystem::exists(path)) {
        for (const auto& entry : std::filesystem::directory_iterator(path)) {
            auto name = entry.path().filename().string();
            if (name.starts_with("node")) {
                options.numa_nodes = {static_cast<unsigned>(std::stoul(name.substr(4)))};
                break;
            }
        }
    }
    rt::scheduler pinned{1, options};
    auto result = pinned.submit(0, []() -> rt::task<unsigned> {
        co_await rt::this_shard::yield();
        co_return static_cast<unsigned>(sched_getcpu());
    });
    CHECK(result.get() == cpu);
#if defined(SYS_get_mempolicy) && defined(SYS_set_mempolicy)
    if (!options.numa_nodes.empty()) {
        options.prefer_numa_memory = true;
        const auto node = options.numa_nodes.front();
        try {
            rt::scheduler preferred{1, options};
            preferred
                .submit(0,
                        [node]() -> rt::task<void> {
                            constexpr auto bits = sizeof(unsigned long) * 8;
                            unsigned long mask[4096 / bits]{};
                            int mode = 0;
                            if (syscall(SYS_get_mempolicy, &mode, mask, 4096UL, nullptr, 0) != 0) {
                                throw std::system_error(errno, std::generic_category(),
                                                        "get_mempolicy");
                            }
                            CHECK(mode == MPOL_PREFERRED);
                            CHECK(node < 4096 && (mask[node / bits] & (1UL << (node % bits))));
                            co_return;
                        })
                .get();
        } catch (const std::system_error& error) {
            // Some container profiles disallow NUMA system calls.
            CHECK(error.code().value() == EPERM || error.code().value() == ENOSYS ||
                  error.code().value() == EACCES);
        }
        options.prefer_numa_memory = false;
    }
#endif
    options.numa_nodes = {std::numeric_limits<unsigned>::max()};
    expect_throw<std::invalid_argument>([&] { rt::scheduler invalid{1, options}; });
#endif
}

int main() {
    check_overflow();
    check_exchange(1, 0);
    check_exchange(128, 512);
    check_exchange(0, 1);
    check_close_during_send();
    check_frames();
    check_aligned_frames();
    check_placement();
}
