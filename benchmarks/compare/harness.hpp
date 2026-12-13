#pragma once

#include <sched.h>
#include <sys/resource.h>

#include <algorithm>
#include <array>
#include <barrier>
#include <cerrno>
#include <chrono>
#include <coroutine>
#include <cstddef>
#include <functional>
#include <iomanip>
#include <iostream>
#include <latch>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

namespace bench {
inline constexpr std::size_t workers = 4;

struct job {
    std::size_t id;
    std::size_t yields;
    const std::function<void()>* setup = nullptr;

    void start() const {
        if (setup) {
            (*setup)();
        }
    }
};

using clock = std::chrono::steady_clock;
using cpu_list = std::array<int, 2 * workers>;
inline constexpr auto warmup_time = std::chrono::milliseconds{50};

inline double elapsed_ns(clock::time_point start, clock::time_point end) {
    return std::chrono::duration<double, std::nano>(end - start).count();
}

inline cpu_list parse_cpus(int argc, char** argv) {
    cpu_list cpus;
    if (argc != static_cast<int>(cpus.size()) + 2) {
        throw std::invalid_argument("expected BACKEND P0 P1 P2 P3 W0 W1 W2 W3");
    }
    for (std::size_t i = 0; i < cpus.size(); ++i) {
        cpus[i] = std::stoi(argv[i + 2]);
        if (cpus[i] < 0 || cpus[i] >= CPU_SETSIZE) {
            throw std::invalid_argument("CPU outside cpu_set_t range");
        }
    }
    return cpus;
}

inline void pin(int cpu) {
    cpu_set_t mask;
    CPU_ZERO(&mask);
    CPU_SET(cpu, &mask);
    if (sched_setaffinity(0, sizeof(mask), &mask) != 0) {
        throw std::system_error(errno, std::generic_category(), "sched_setaffinity");
    }
}

inline void check(std::size_t actual, std::size_t expected) {
    if (actual != expected) {
        throw std::runtime_error("unexpected task result");
    }
}

template <class Backend>
using result = decltype(std::declval<Backend&>().submit(0, job{}));

template <class Backend>
double yield_cost(Backend& scheduler, std::size_t tasks) {
    constexpr std::size_t repetitions = 1 << 20;
    // Keep the worker occupied until all peers are queued, even on executors
    // that drain their entire local queue before accepting external work.
    std::latch entered{1}, release{1};
    const std::function<void()> wait = [&] {
        entered.count_down();
        release.wait();
    };
    std::vector<result<Backend>> results;
    results.reserve(tasks);
    auto gate = scheduler.submit(0, {0, 0, &wait});
    entered.wait();
    try {
        for (std::size_t i = 0; i < tasks; ++i) {
            results.push_back(scheduler.submit(0, {i, repetitions / tasks}));
        }
    } catch (...) {
        release.count_down();
        gate.get();
        throw;
    }
    const auto start = clock::now();
    release.count_down();
    gate.get();
    for (std::size_t i = 0; i < tasks; ++i) {
        check(results[i].get(), i);
    }
    return elapsed_ns(start, clock::now()) / repetitions;
}

struct latency {
    double p50_ns;
    double p99_ns;
    double voluntary_switches;
};

inline long voluntary_switches() {
    rusage usage{};
    if (getrusage(RUSAGE_SELF, &usage) != 0) {
        throw std::system_error(errno, std::generic_category(), "getrusage");
    }
    return usage.ru_nvcsw;
}

template <class Backend>
latency round_trip(Backend& scheduler) {
    constexpr std::size_t samples = 10'000;
    std::vector<double> times(samples);
    const auto before = voluntary_switches();
    for (std::size_t i = 0; i < samples; ++i) {
        const auto start = clock::now();
        auto value = scheduler.submit(0, {i, 0}).get();
        times[i] = elapsed_ns(start, clock::now());
        check(value, i);
    }
    const auto switches = voluntary_switches() - before;
    std::ranges::sort(times);
    return {times[samples / 2 - 1], times[samples * 99 / 100 - 1],
            static_cast<double>(switches) / samples};
}

// Each producer has a bounded window of results. Exclude thread creation,
// affinity, buffer reservation and teardown. Include submission and get().
template <class Backend>
double throughput(Backend& scheduler, const cpu_list& cpus, std::size_t producers,
                  std::size_t targets, std::size_t yields, bool paired = false) {
    constexpr std::size_t per_producer = 32'768;
    constexpr std::size_t window = 512;
    clock::time_point start;
    std::barrier ready(producers, [&]() noexcept { start = clock::now(); });
    std::array<clock::time_point, workers> ends{};
    std::vector<std::jthread> senders;
    for (std::size_t p = 0; p < producers; ++p) {
        senders.emplace_back([&, p] {
            pin(cpus[p]);
            std::vector<result<Backend>> pending;
            pending.reserve(window);
            ready.arrive_and_wait();
            for (std::size_t offset = 0; offset < per_producer; offset += window) {
                const auto first = p * per_producer + offset;
                for (std::size_t i = 0; i < window; ++i) {
                    const auto lane = paired ? p : (i + p) % targets;
                    pending.push_back(scheduler.submit(lane, {first + i, yields}));
                }
                for (std::size_t i = 0; i < window; ++i) {
                    check(pending[i].get(), first + i);
                }
                pending.clear();
            }
            ends[p] = clock::now();
        });
    }
    for (auto& sender : senders) {
        sender.join();
    }
    return per_producer * producers * 1e9 / elapsed_ns(start, std::ranges::max(ends));
}

template <class Backend>
void run(Backend&& scheduler, const cpu_list& cpus) {
    pin(cpus[0]);
    for (std::size_t i = 0; i < workers; ++i) {
        const std::function<void()> bind = [&, i] {
            pin(cpus[workers + i]);
        };
        check(scheduler.submit(i, {i, 0, &bind}).get(), i);
        check(scheduler.submit(i, {i, 50'000}).get(), i);
    }
    for (std::size_t i = 0; i < 1000; ++i) {
        check(scheduler.submit(0, {i, 0}).get(), i);
    }

    // The fastest loop finishes in a few milliseconds. Give every worker
    // running that loop the same minimum time under load before sampling.
    const auto deadline = clock::now() + warmup_time;
    do {
        check(scheduler.submit(0, {0, 65'536}).get(), 0);
    } while (clock::now() < deadline);

    const auto single = yield_cost(scheduler, 1);
    const auto group = yield_cost(scheduler, 64);
    const auto [p50, p99, switches] = round_trip(scheduler);
    std::cout << std::fixed << std::setprecision(4) << single << ',' << group << ',' << p50 << ','
              << p99 << ',' << switches;
    for (auto yields : {0, 1, 4, 16, 32, 64}) {
        std::cout << ',' << throughput(scheduler, cpus, 1, 1, yields);
    }
    std::cout << ',' << throughput(scheduler, cpus, 1, workers, 0) << ','
              << throughput(scheduler, cpus, workers, workers, 0) << ','
              << throughput(scheduler, cpus, workers, workers, 0, true) << '\n';
}

// Both implementations run this loop on shard 0. The external thread and
// runtime startup are outside the timed interval, even for a single request.
template <template <class> class Task, class Submit>
Task<double> exchange(Submit submit, std::size_t window) {
    constexpr std::size_t count = 32'768;
    std::vector<decltype(submit(std::size_t{}))> pending;
    pending.reserve(window);
    const auto start = clock::now();
    for (std::size_t base = 0; base < count; base += window) {
        for (std::size_t i = 0; i < window; ++i) {
            pending.push_back(submit(base + i));
        }
        for (std::size_t i = 0; i < window; ++i) {
            const auto id = co_await std::move(pending[i]);
            check(id, base + i);
        }
        pending.clear();
    }
    co_return elapsed_ns(start, clock::now()) / count;
}

template <template <class> class Task, class Submit>
Task<void> measure_shards(Submit submit) {
    const auto deadline = clock::now() + warmup_time;
    do {
        co_await exchange<Task>(submit, 64);
    } while (clock::now() < deadline);
    std::array<double, 8> ns{};
    for (std::size_t i = 0; i < ns.size(); ++i) {
        ns[i] = co_await exchange<Task>(submit, 1u << i);
    }
    std::cout << std::fixed << std::setprecision(4);
    for (std::size_t i = 0; i < ns.size(); ++i) {
        std::cout << (i ? "," : "") << ns[i];
    }
    std::cout << '\n';
}
} // namespace bench
