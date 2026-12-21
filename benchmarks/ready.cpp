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
constexpr std::size_t warmup = 4;

rt::task<> worker(std::size_t rounds) {
    for (std::size_t i = 0; i < rounds; ++i) {
        co_await rt::this_shard::yield();
    }
}

rt::task<> driver(std::size_t rounds, double& ns) {
    for (std::size_t i = 0; i < warmup; ++i) {
        co_await rt::this_shard::yield();
    }
    // The driver runs first among the peers. Each of its yields completes
    // one full FIFO rotation. Workers finish only after the final timestamp.
    const auto start = bench_clock::now();
    for (std::size_t i = 0; i < rounds; ++i) {
        co_await rt::this_shard::yield();
    }
    const auto elapsed = std::chrono::duration<double, std::nano>(bench_clock::now() - start);
    ns = elapsed.count() / static_cast<double>(turns);
}

rt::task<double> measure(std::size_t width, bool shuffle) {
    const auto rounds = turns / width;
    std::vector<rt::task<>> jobs;
    jobs.reserve(width);
    double ns = 0;
    jobs.push_back(driver(rounds, ns));
    for (std::size_t i = 1; i < width; ++i) {
        jobs.push_back(worker(warmup + rounds));
    }
    // Keep the driver first and vary peer FIFO order independently of
    // frame allocation order. All peers enter the queue in one batch.
    if (shuffle) {
        std::shuffle(jobs.begin() + 1, jobs.end(), std::mt19937{489});
    }
    co_await rt::when_all{std::move(jobs)};
    co_return ns;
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
            const auto ns = pool.submit(0, [=] { return measure(width, shuffle); }).get();
            std::cout << (shuffle ? "shuffled_" : "ordered_") << width << ',' << turns << ',' << ns
                      << '\n';
        }
    }
}
