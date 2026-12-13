#include <okonomiyaki/runtime/scheduler.hpp>

#ifdef OKONOMIYAKI_CALLGRIND
#include <valgrind/callgrind.h>
#endif

#include <algorithm>
#include <array>
#include <chrono>
#include <iomanip>
#include <iostream>
#include <numeric>
#include <random>
#include <string>

namespace rt = okonomiyaki::runtime;

namespace {
using clock_type = std::chrono::steady_clock;

template <std::size_t Count, bool Shuffled = false>
void measure(std::pmr::memory_resource& pool, std::size_t size, std::size_t alignment,
             const char* suffix = "") {
    constexpr std::size_t rounds = 1'048'576 / Count;
    const auto name = std::to_string(size) + "_align" + std::to_string(alignment) + "_batch" +
                      std::to_string(Count) + (Shuffled ? "_shuffled" : "") + suffix;
    std::array<void*, Count> blocks;
    std::array<std::size_t, Count> order;
    if constexpr (Shuffled) {
        // Every batch uses the same permutation. Only the indexed reads
        // and releases, not the random number generator, are timed.
        std::iota(order.begin(), order.end(), 0U);
        std::shuffle(order.begin(), order.end(), std::mt19937{489});
    }
    auto batch = [&] {
        for (auto& block : blocks) {
            block = pool.allocate(size, alignment);
        }
        if constexpr (Shuffled) {
            for (auto i : order) {
                pool.deallocate(blocks[i], size, alignment);
            }
        } else {
            for (auto* block : blocks) {
                pool.deallocate(block, size, alignment);
            }
        }
    };
    for (std::size_t i = 0; i < 256; ++i) {
        batch();
    }
    const auto start = clock_type::now();
#ifdef OKONOMIYAKI_CALLGRIND
    CALLGRIND_START_INSTRUMENTATION;
    CALLGRIND_ZERO_STATS;
#endif
    for (std::size_t i = 0; i < rounds; ++i) {
        batch();
    }
#ifdef OKONOMIYAKI_CALLGRIND
    CALLGRIND_DUMP_STATS_AT(name.c_str());
    CALLGRIND_STOP_INSTRUMENTATION;
#endif
    const auto elapsed = std::chrono::duration<double, std::nano>(clock_type::now() - start);
    std::cout << name << ',' << rounds * Count << ',' << elapsed.count() / (rounds * Count) << '\n';
}

rt::task<> run() {
    auto& pool = *rt::this_shard::resource();
    // Compare splitting the initial free span with repeatedly taking a
    // single free page between two live neighbours.
    measure<1>(pool, 4096, 16);
    auto* first = pool.allocate(4096, 16);
    auto* middle = pool.allocate(4096, 16);
    auto* last = pool.allocate(4096, 16);
    pool.deallocate(middle, 4096, 16);
    measure<1>(pool, 4096, 16, "_hole");
    pool.deallocate(first, 4096, 16);
    pool.deallocate(last, 4096, 16);
    measure<1>(pool, 64, 16);
    measure<128>(pool, 64, 16);
    measure<128>(pool, 128, 64);
    measure<32>(pool, 1024, 16);
    measure<16>(pool, 4096, 16);
    measure<8>(pool, 24576, 4096);
    measure<8>(pool, 8192, 16384);
    // Repeated over-aligned allocations leave gaps too small for the
    // next aligned block. Watch for a linear scan on every allocation.
    measure<512>(pool, 8192, 16384);
    // Cross the small-block cache limit and include refill and trim costs.
    measure<2048>(pool, 64, 16);
    measure<1025>(pool, 64, 16);
    measure<2048, true>(pool, 64, 16);
    measure<2048, true>(pool, 1024, 16);
    co_return;
}
} // namespace

int main(int argc, char** argv) {
    rt::scheduler_options options;
    if (argc == 2) {
        options.cpus = {static_cast<unsigned>(std::stoul(argv[1]))};
    } else if (argc != 1) {
        std::cerr << "Usage: " << argv[0] << " [cpu]\n";
        return 2;
    }
    std::cout << std::fixed << std::setprecision(4) << "workload,operations,ns_per_op\n";
    rt::scheduler scheduler{1, options};
    scheduler.submit(0, run).get();
}
