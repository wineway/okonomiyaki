#include <okonomiyaki/runtime/scheduler.hpp>

#include <array>
#include <chrono>
#include <iostream>
#include <string>
#include <string_view>

namespace rt = okonomiyaki::runtime;
using bench_clock = std::chrono::steady_clock;

double elapsed(bench_clock::time_point start, std::size_t count) {
    return std::chrono::duration<double, std::nano>(bench_clock::now() - start).count() /
           static_cast<double>(count);
}

rt::task<std::size_t> child(std::size_t id) {
    co_await rt::this_shard::yield();
    co_return id;
}

struct frame_result {
    double ns;
    std::size_t requests;
    std::size_t hits;
};

rt::task<frame_result> nested() {
    constexpr std::size_t count = 500'000;
    const auto before = rt::this_shard::frame_stats();
    const auto start = bench_clock::now();
    for (std::size_t i = 0; i < count; ++i) {
        const auto result = co_await child(i);
        if (result != i) {
            throw std::runtime_error("unexpected child result");
        }
    }
    const auto ns = elapsed(start, count);
    const auto after = rt::this_shard::frame_stats();
    co_return frame_result{ns, after.requests - before.requests, after.hits - before.hits};
}

// Drive both the request and the awaited response from inside the scheduler.
// The external-producer benchmark does not use the per-shard SPSC channels.
rt::task<double> exchange(rt::scheduler& scheduler, std::size_t window) {
    constexpr std::size_t count = 32'768;
    std::array<rt::future<std::size_t>, 64> pending;
    const auto start = bench_clock::now();
    for (std::size_t base = 0; base < count; base += window) {
        for (std::size_t i = 0; i < window; ++i) {
            pending[i] =
                scheduler.submit(1, [id = base + i]() -> rt::task<std::size_t> { co_return id; });
        }
        for (std::size_t i = 0; i < window; ++i) {
            const auto id = co_await std::move(pending[i]);
            if (id != base + i) {
                throw std::runtime_error("unexpected remote result");
            }
        }
    }
    co_return elapsed(start, count);
}

void count_transport(rt::scheduler_options options) {
    std::cout
        << "profile,requests,request_batches,responses,response_batches,signals,notifications,"
           "task_upstream_allocations,future_pool_requests,future_pool_upstream_allocations\n";
    for (std::string_view name : {"default", "no_batch", "no_states", "no_jobs"}) {
        auto profile = options;
        if (name == "no_batch") {
            profile.batch_size = 1;
        }
        profile.pool_future_states = name != "no_states";
        profile.pool_remote_tasks = name != "no_jobs";
        rt::scheduler scheduler{2, profile};
        scheduler.submit(0, [&] { return exchange(scheduler, 64); }).get();
        auto snapshot = []() -> rt::task<rt::transport_stats> {
            co_return rt::this_shard::transport();
        };
        const auto sent = scheduler.submit(0, snapshot).get();
        const auto replied = scheduler.submit(1, snapshot).get();
        std::cout << name << ',' << sent.requests << ',' << sent.request_batches << ','
                  << replied.responses << ',' << replied.response_batches << ','
                  << sent.signals + replied.signals << ','
                  << sent.notifications + replied.notifications << ','
                  << sent.task_upstream_allocations << ',' << sent.future_allocations << ','
                  << sent.future_upstream_allocations << '\n';
    }
}

int main(int argc, char** argv) {
    rt::scheduler_options base;
    const bool transport = argc > 1 && std::string_view{argv[1]} == "--transport";
    const int first = transport ? 2 : 1;
    if (argc == first + 2) {
        base.cpus = {static_cast<unsigned>(std::stoul(argv[first])),
                     static_cast<unsigned>(std::stoul(argv[first + 1]))};
    } else if (argc != first) {
        std::cerr << "Usage: okonomiyaki_paths [--transport] [cpu0 cpu1]\n";
        return 2;
    }
    if (transport) {
        count_transport(base);
        return 0;
    }
    constexpr std::array names{"default", "no_ring", "no_cache", "no_spin"};
    std::cout
        << "round,profile,nested_ns,frame_requests,frame_hits,remote_single_ns,remote_batch_ns\n";
    for (std::size_t round = 0; round < 12; ++round) {
        for (std::size_t i = 0; i < names.size(); ++i) {
            auto options = base;
            const auto mode = (round + i) % names.size();
            if (mode == 1) {
                options.ring_capacity = 0;
            } else if (mode == 2) {
                options.frames_per_size = 0;
            } else if (mode == 3) {
                options.spin_limit = 0;
            }
            rt::scheduler scheduler{2, options};
            scheduler.submit(0, [&] { return exchange(scheduler, 64); }).get();
            const auto frames = scheduler.submit(0, nested).get();
            const auto single = scheduler.submit(0, [&] { return exchange(scheduler, 1); }).get();
            const auto batch = scheduler.submit(0, [&] { return exchange(scheduler, 64); }).get();
            std::cout << round + 1 << ',' << names[mode] << ',' << frames.ns << ','
                      << frames.requests << ',' << frames.hits << ',' << single << ',' << batch
                      << std::endl;
        }
    }
}
