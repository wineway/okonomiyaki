#include <okonomiyaki/runtime/scheduler.hpp>

#include <algorithm>
#include <array>
#include <charconv>
#include <chrono>
#include <exception>
#include <iostream>
#include <span>
#include <stdexcept>
#include <string_view>
#include <utility>
#include <vector>

namespace rt = okonomiyaki::runtime;

namespace {
using bench_clock = std::chrono::steady_clock;
using timestamp = bench_clock::time_point;
using ns = std::chrono::nanoseconds;
constexpr std::size_t window = 64;
constexpr std::size_t rounds = 4096;

rt::task<std::size_t> value(std::size_t id) {
    co_return id;
}

// One driver per worker. Use the same routes and in-flight limit for every
// batch size. Read the clock per window only in the separate latency pass.
rt::task<timestamp> drive(rt::scheduler& scheduler, rt::future<void> start, std::size_t count,
                          std::span<ns> samples) {
    std::array<rt::future<std::size_t>, window> pending;
    std::array<std::size_t, window> targets;
    const auto id = rt::this_shard::id();
    const auto shards = scheduler.shard_count();
    for (std::size_t i = 0; i < window; ++i) {
        targets[i] = (id + 1 + i % (shards - 1)) % shards;
    }
    co_await std::move(start);
    for (std::size_t r = 0; r < count; ++r) {
        const auto base = (id * count + r) * window;
        const auto begin = samples.empty() ? timestamp{} : bench_clock::now();
        for (std::size_t i = 0; i < window; ++i) {
            pending[i] = scheduler.submit(targets[i], [key = base + i] { return value(key); });
        }
        for (std::size_t i = 0; i < window; ++i) {
            if (co_await std::move(pending[i]) != base + i) {
                throw std::runtime_error("unexpected remote result");
            }
        }
        if (!samples.empty()) {
            samples[r] = std::chrono::duration_cast<ns>(bench_clock::now() - begin);
        }
    }
    co_return bench_clock::now();
}

ns run(rt::scheduler& scheduler, std::size_t count, std::span<ns> samples = {}) {
    std::vector<rt::promise<void>> starts(scheduler.shard_count());
    std::vector<rt::future<timestamp>> drivers;
    drivers.reserve(starts.size());
    for (std::size_t i = 0; i < starts.size(); ++i) {
        auto slice = samples.empty() ? samples : samples.subspan(i * count, count);
        drivers.push_back(scheduler.submit(
            i, [&scheduler, start = starts[i].get_future(), count, slice]() mutable {
                return drive(scheduler, std::move(start), count, slice);
            }));
    }
    const auto begin = bench_clock::now();
    for (auto& start : starts) {
        start.set_value();
    }
    auto end = begin;
    for (auto& driver : drivers) {
        end = std::max(end, driver.get());
    }
    return std::chrono::duration_cast<ns>(end - begin);
}

rt::transport_stats totals(rt::scheduler& scheduler) {
    rt::transport_stats sum;
    for (std::size_t i = 0; i < scheduler.shard_count(); ++i) {
        auto snapshot = []() -> rt::task<rt::transport_stats> {
            co_return rt::this_shard::transport();
        };
        const auto stats = scheduler.submit(i, snapshot).get();
        sum.requests += stats.requests;
        sum.responses += stats.responses;
        sum.signals += stats.signals;
        sum.notifications += stats.notifications;
    }
    return sum;
}
} // namespace

int main(int argc, char** argv) try {
    rt::scheduler_options options;
    auto parse = [](std::string_view text, auto& number) {
        const auto end = text.data() + text.size();
        auto [pos, error] = std::from_chars(text.data(), end, number);
        return error == std::errc{} && pos == end;
    };
    if (argc < 2 || argc == 3 || !parse(argv[1], options.batch_size) || !options.batch_size) {
        std::cerr << "Usage: okonomiyaki_fanout BATCH [CPU0 CPU1 ...]\n";
        return 2;
    }
    for (int i = 2; i < argc; ++i) {
        if (!parse(argv[i], options.cpus.emplace_back())) {
            std::cerr << "Invalid CPU number\n";
            return 2;
        }
    }
    const auto shards = options.cpus.empty() ? 4 : options.cpus.size();
    std::vector<ns> samples(shards * rounds);
    rt::scheduler scheduler{shards, options};
    run(scheduler, 128);
    const auto before = totals(scheduler);
    const auto elapsed = run(scheduler, rounds);
    const auto after = totals(scheduler);
    const auto tasks = shards * rounds * window;
    if (after.requests - before.requests != tasks || after.responses - before.responses != tasks) {
        throw std::runtime_error("incomplete remote traffic");
    }
    run(scheduler, rounds, samples);
    std::sort(samples.begin(), samples.end());
    auto percentile = [&](std::size_t p) {
        return samples[(samples.size() * p + 99) / 100 - 1];
    };
    std::cout << "shards,batch_size,window,tasks,elapsed_ns,signals,notifications,"
                 "window_p50_ns,window_p99_ns\n"
              << shards << ',' << options.batch_size << ',' << window << ',' << tasks << ','
              << elapsed.count() << ',' << after.signals - before.signals << ','
              << after.notifications - before.notifications << ',' << percentile(50).count() << ','
              << percentile(99).count() << '\n';
    return 0;
} catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
}
