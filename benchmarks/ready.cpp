#include <okonomiyaki/runtime/scheduler.hpp>

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <iostream>
#include <random>
#include <string>
#include <utility>
#include <vector>

namespace rt = okonomiyaki::runtime;

namespace {
using bench_clock = std::chrono::steady_clock;
constexpr std::size_t turns = 2'097'152;

rt::task<> worker(std::size_t rounds) {
    for (std::size_t i = 0; i < rounds; ++i) {
        co_await rt::this_shard::yield();
    }
}

rt::task<double> measure(rt::scheduler& pool, std::size_t width, bool shuffle) {
    constexpr std::size_t warmup = 4;
    const auto rounds = turns / width;
    std::vector<rt::task<>> jobs;
    std::vector<rt::future<void>> results;
    jobs.reserve(width - 1);
    results.reserve(width - 1);
    for (std::size_t i = 1; i < width; ++i) {
        jobs.push_back(worker(warmup + rounds));
    }
    // Change FIFO order independently of frame allocation order.
    if (shuffle) {
        std::shuffle(jobs.begin(), jobs.end(), std::mt19937{489});
    }
    for (auto& job : jobs) {
        results.push_back(pool.submit(0, std::move(job)));
    }
    for (std::size_t i = 0; i < warmup; ++i) {
        co_await rt::this_shard::yield();
    }
    // The driver is the last of width peers. Each of its yields completes
    // one full FIFO rotation. Workers finish only after the final timestamp.
    const auto start = bench_clock::now();
    for (std::size_t i = 0; i < rounds; ++i) {
        co_await rt::this_shard::yield();
    }
    const auto elapsed = std::chrono::duration<double, std::nano>(bench_clock::now() - start);
    for (auto& result : results) {
        co_await std::move(result);
    }
    co_return elapsed.count() / static_cast<double>(turns);
}
} // namespace

int main(int argc, char** argv) {
    rt::scheduler_options options;
    options.memory_per_shard = 64 * 1024 * 1024;
    if (argc == 2) {
        options.cpus = {static_cast<unsigned>(std::stoul(argv[1]))};
    } else if (argc != 1) {
        std::cerr << "Usage: okonomiyaki_ready [cpu]\n";
        return 2;
    }
    std::cout << "workload,operations,ns_per_op\n";
    for (std::size_t width : {64u, 512u, 4096u, 32768u, 131072u}) {
        for (bool shuffle : {false, true}) {
            rt::scheduler pool(1, options);
            const auto ns = pool.submit(0, measure(pool, width, shuffle)).get();
            std::cout << (shuffle ? "shuffled_" : "ordered_") << width << ',' << turns << ',' << ns
                      << '\n';
        }
    }
}
