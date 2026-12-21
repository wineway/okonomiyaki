#pragma once

#include <okonomiyaki/runtime/scheduler.hpp>

#ifdef OKONOMIYAKI_CALLGRIND
#include <valgrind/callgrind.h>
#endif

#include <chrono>
#include <iomanip>
#include <iostream>
#include <stdexcept>
#include <string>

namespace local_bench {
namespace rt = okonomiyaki::runtime;
using bench_clock = std::chrono::steady_clock;

inline void verify(std::size_t actual, std::size_t expected) {
    if (actual != expected) {
        throw std::runtime_error("wrong local result");
    }
}

inline rt::task<> sample(const char* name, rt::task<> test, std::size_t count) {
    const auto frames = rt::this_shard::frame_stats();
    const auto transport = rt::this_shard::transport();
    const auto start = bench_clock::now();
#ifdef OKONOMIYAKI_CALLGRIND
    CALLGRIND_START_INSTRUMENTATION;
    CALLGRIND_ZERO_STATS;
#endif
    co_await std::move(test);
#ifdef OKONOMIYAKI_CALLGRIND
    CALLGRIND_DUMP_STATS_AT(name);
    CALLGRIND_STOP_INSTRUMENTATION;
#endif
    const auto elapsed = std::chrono::duration<double, std::nano>(bench_clock::now() - start);
    const auto after = rt::this_shard::frame_stats();
    const auto used = rt::this_shard::transport();
    const auto requests = after.requests - frames.requests;
    std::cout << name << ',' << count << ',' << elapsed.count() / static_cast<double>(count) << ','
              << requests << ',' << requests - (after.hits - frames.hits) << ','
              << used.future_allocations - transport.future_allocations << '\n';
}

inline int measure(int argc, char** argv, rt::task<> (*run)(rt::scheduler&)) {
    rt::scheduler_options options;
    if (argc == 2) {
        options.cpus = {static_cast<unsigned>(std::stoul(argv[1]))};
    } else if (argc != 1) {
        std::cerr << "Usage: " << argv[0] << " [cpu]\n";
        return 2;
    }
    std::cout << std::fixed << std::setprecision(4)
              << "workload,operations,ns_per_op,frame_requests,frame_misses,future_allocations\n";
    rt::scheduler scheduler{1, options};
    scheduler.submit(0, [&] { return run(scheduler); }).get();
    return 0;
}
} // namespace local_bench
