#include <okonomiyaki/runtime/scheduler.hpp>

#include <chrono>
#include <iomanip>
#include <iostream>
#include <stdexcept>
#include <string>

namespace rt = okonomiyaki::runtime;

namespace {
using bench_clock = std::chrono::steady_clock;

// Keep the requested payload live across the suspension. Touch one byte at
// a varying position so timing large frames does not mostly measure memset.
template <std::size_t Bytes>
rt::task<unsigned> descend(unsigned depth, unsigned seed) {
    volatile unsigned char payload[Bytes];
    payload[seed % Bytes] = static_cast<unsigned char>(depth);
    unsigned sum = 0;
    if (depth > 1) {
        sum = co_await descend<Bytes>(depth - 1, seed + 1);
    }
    co_return sum + payload[seed % Bytes];
}

template <std::size_t Bytes, bool Submit>
rt::task<> measure(rt::scheduler& pool, unsigned depth, unsigned round, std::size_t stack_bytes) {
    auto call = [&](unsigned seed) {
        if constexpr (Submit) {
            return pool.submit(0, [=] { return descend<Bytes>(depth, seed); });
        } else {
            return descend<Bytes>(depth, seed);
        }
    };
    const unsigned count = (1U << 19) / depth;
    for (unsigned i = 0; i < 1024; ++i) {
        co_await call(i);
    }
    const auto before = rt::this_shard::frame_stats();
    const auto start = bench_clock::now();
    unsigned sum = 0;
    for (unsigned i = 0; i < count; ++i) {
        sum += co_await call(i);
    }
    const auto elapsed = std::chrono::duration<double, std::nano>(bench_clock::now() - start);
    const auto after = rt::this_shard::frame_stats();
    if (sum != count * depth * (depth + 1) / 2) {
        throw std::runtime_error("incorrect nested result");
    }
    std::cout << round << ',' << (Submit ? "submit" : "nested") << ',' << stack_bytes << ','
              << Bytes << ',' << depth << ',' << elapsed.count() / (count * depth) << ','
              << after.requests - before.requests << ',' << after.hits - before.hits << ','
              << after.stack_frames - before.stack_frames << '\n';
}

template <bool Submit>
rt::task<> run(rt::scheduler& pool, unsigned round, std::size_t stack_bytes) {
    co_await measure<1, Submit>(pool, 1, round, stack_bytes);
    co_await measure<1, Submit>(pool, 32, round, stack_bytes);
    co_await measure<1, Submit>(pool, 128, round, stack_bytes);
    co_await measure<1024, Submit>(pool, 16, round, stack_bytes);
    co_await measure<3072, Submit>(pool, 4, round, stack_bytes);
}
} // namespace

int main(int argc, char** argv) {
    rt::scheduler_options options;
    if (argc > 3) {
        std::cerr << "Usage: okonomiyaki_frame_stack [cpu [stack_bytes]]\n";
        return 2;
    }
    if (argc > 1) {
        options.cpus = {static_cast<unsigned>(std::stoul(argv[1]))};
    }
    const auto bytes = argc > 2 ? std::stoul(argv[2]) : 32 * 1024UL;
    std::cout << std::fixed << std::setprecision(4)
              << "round,workload,stack_bytes,payload_bytes,depth,ns_per_call,"
                 "requests,hits,stack_frames\n";
    for (unsigned round = 1; round <= 12; ++round) {
        for (unsigned i = 0; i < 2; ++i) {
            options.frame_stack_bytes = (round + i) % 2 ? bytes : 0;
            rt::scheduler pool{1, options};
            pool.submit(0, [&] { return run<false>(pool, round, options.frame_stack_bytes); })
                .get();
            pool.submit(0, [&] { return run<true>(pool, round, options.frame_stack_bytes); }).get();
        }
    }
}
