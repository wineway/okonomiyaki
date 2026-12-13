#include <okonomiyaki/runtime/scheduler.hpp>

#include <array>
#include <chrono>
#include <iomanip>
#include <iostream>
#include <vector>

namespace rt = okonomiyaki::runtime;
using bench_clock = std::chrono::steady_clock;

double ns_per_op(bench_clock::time_point start, std::size_t operations) {
    const auto elapsed = std::chrono::duration<double, std::nano>(bench_clock::now() - start);
    return elapsed.count() / static_cast<double>(operations);
}

double allocation_pairs(std::pmr::memory_resource& resource) {
    constexpr std::size_t rounds = 10'000;
    constexpr std::size_t bytes = 64;
    std::array<void*, 128> blocks;
    auto batch = [&] {
        for (auto& block : blocks) {
            block = resource.allocate(bytes);
        }
        for (auto* block : blocks) {
            resource.deallocate(block, bytes);
        }
    };
    batch();
    const auto start = bench_clock::now();
    for (std::size_t i = 0; i < rounds; ++i) {
        batch();
    }
    return ns_per_op(start, rounds * blocks.size());
}

rt::task<double> local_yield() {
    constexpr std::size_t rounds = 1'000'000;
    co_await rt::this_shard::yield();
    const auto start = bench_clock::now();
    for (std::size_t i = 0; i < rounds; ++i) {
        co_await rt::this_shard::yield();
    }
    co_return ns_per_op(start, rounds);
}

double submissions(rt::scheduler& scheduler) {
    constexpr std::size_t count = 50'000;
    std::vector<rt::future<void>> results;
    results.reserve(count);
    const auto start = bench_clock::now();
    for (std::size_t i = 0; i < count; ++i) {
        results.push_back(
            scheduler.submit(i % scheduler.shard_count(), []() -> rt::task<void> { co_return; }));
    }
    for (auto& result : results) {
        result.get();
    }
    return ns_per_op(start, count);
}

int main() {
    rt::scheduler scheduler{2};
    std::cout << std::fixed << std::setprecision(2);
    auto pooled = scheduler.submit(
        0, []() -> rt::task<double> { co_return allocation_pairs(*rt::this_shard::resource()); });
    auto upstream = scheduler.submit(0, []() -> rt::task<double> {
        co_return allocation_pairs(*std::pmr::new_delete_resource());
    });
    std::cout << "64 B allocate + deallocate (pool): " << pooled.get() << " ns/op\n";
    std::cout << "64 B allocate + deallocate (new/delete): " << upstream.get() << " ns/op\n";
    std::cout << "local yield + resume: " << scheduler.submit(0, local_yield).get() << " ns/op\n";
    std::cout << "batched submit + get (1 producer, 2 shards): " << submissions(scheduler)
              << " ns/op\n";
}
