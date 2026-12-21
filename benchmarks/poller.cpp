#include <okonomiyaki/runtime/scheduler.hpp>

#include <algorithm>
#include <chrono>
#include <iostream>
#include <string>
#include <vector>

namespace rt = okonomiyaki::runtime;

namespace {
using clock_type = std::chrono::steady_clock;
using timestamp = clock_type::time_point;
using nanoseconds = std::chrono::duration<double, std::nano>;

// Both the probe and the waiter run on the same shard. The first poller
// counts full rounds without reading the clock on each idle pass.
struct probe {
    std::size_t remaining = 0;
    rt::promise<timestamp>* pending = nullptr;

    rt::poll_result poll(rt::poll_phase phase) noexcept {
        if (phase == rt::poll_phase::draining) {
            return rt::poll_result::drained;
        }
        if (pending && --remaining == 0) {
            auto* event = std::exchange(pending, nullptr);
            event->set_value(clock_type::now());
            return rt::poll_result::busy;
        }
        return rt::poll_result::idle;
    }

    rt::future<timestamp> after(rt::promise<timestamp>& event, std::size_t rounds) {
        remaining = rounds;
        pending = &event;
        return event.get_future();
    }
};

struct sample {
    double idle_ns;
    double p50_ns;
    double p99_ns;
};

rt::task<sample> measure(probe& source) {
    constexpr std::size_t rounds = 2'000'000;
    constexpr std::size_t events = 100'000;
    std::vector<double> latency(events);
    rt::promise<timestamp> warmup, idle;
    const auto start = co_await source.after(warmup, rounds / 4);
    const auto end = co_await source.after(idle, rounds);
    for (auto& ns : latency) {
        rt::promise<timestamp> event;
        const auto published = co_await source.after(event, 1);
        ns = nanoseconds(clock_type::now() - published).count();
    }
    std::sort(latency.begin(), latency.end());
    co_return sample{nanoseconds(end - start).count() / rounds, latency[events / 2],
                     latency[events * 99 / 100]};
}
} // namespace

int main(int argc, char** argv) {
    rt::scheduler_options options;
    if (argc == 2) {
        options.cpus = {static_cast<unsigned>(std::stoul(argv[1]))};
    } else if (argc != 1) {
        std::cerr << "Usage: okonomiyaki_poller [cpu]\n";
        return 2;
    }
    std::cout << "pollers,idle_round_ns,resume_p50_ns,resume_p99_ns\n";
    for (unsigned count : {1, 2, 4, 8}) {
        probe source;
        options.make_pollers = [&](std::size_t) {
            std::vector<rt::poller> list;
            list.emplace_back([&](rt::poll_phase phase) noexcept { return source.poll(phase); });
            for (unsigned i = 1; i < count; ++i) {
                list.emplace_back([](rt::poll_phase phase) noexcept {
                    return phase == rt::poll_phase::draining ? rt::poll_result::drained
                                                             : rt::poll_result::idle;
                });
            }
            return list;
        };
        rt::scheduler scheduler{1, options};
        const auto result = scheduler.submit(0, [&] { return measure(source); }).get();
        scheduler.shutdown();
        std::cout << count << ',' << result.idle_ns << ',' << result.p50_ns << ',' << result.p99_ns
                  << '\n';
    }
}
