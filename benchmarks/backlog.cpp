#include <okonomiyaki/runtime/scheduler.hpp>

#include <algorithm>
#include <charconv>
#include <chrono>
#include <exception>
#include <future>
#include <iostream>
#include <latch>
#include <stdexcept>
#include <string_view>
#include <vector>

namespace rt = okonomiyaki::runtime;

namespace {
using bench_clock = std::chrono::steady_clock;
using timestamp = bench_clock::time_point;
using ns = std::chrono::nanoseconds;
using results = std::vector<rt::future<std::size_t>>;

// Only the receiving shard writes the observations. Include the delay to the
// first poll, which is where a large, previously published snapshot hurts most.
struct probe {
    const std::size_t count;
    const bool returns;
    std::size_t processed = 0;
    std::size_t at_first_poll = 0;
    std::size_t deferrals = 0;
    bool in_order = true;
    timestamp start{}, first_poll{}, first_progress{}, last_poll{}, finish{};
    ns max_gap{};
    rt::promise<void> done;

    probe(std::size_t n, bool recycle) : count(n), returns(recycle) {}

    rt::poll_result poll(rt::poll_phase phase) noexcept {
        if (phase == rt::poll_phase::draining) {
            return rt::poll_result::drained;
        }
        if (start == timestamp{} || finish != timestamp{}) {
            return rt::poll_result::idle;
        }
        const auto now = bench_clock::now();
        const auto stats = rt::this_shard::transport();
        if (returns) {
            processed = stats.future_reclaimed;
        }
        if (first_poll == timestamp{}) {
            first_poll = now;
            at_first_poll = processed;
            last_poll = start;
        }
        max_gap = std::max(max_gap, std::chrono::duration_cast<ns>(now - last_poll));
        last_poll = now;
        if (returns && processed && first_progress == timestamp{}) {
            first_progress = now;
        }
        if (processed == count) {
            finish = now;
            deferrals = stats.remote_deferrals;
            done.set_value();
        }
        return rt::poll_result::idle;
    }
};

rt::task<results> make_results(std::size_t n) {
    results values;
    values.reserve(n);
    for (std::size_t i = 0; i < n; ++i) {
        rt::promise<std::size_t> p;
        values.push_back(p.get_future());
        p.set_value(i);
    }
    co_return values;
}

rt::task<> publish(rt::scheduler& pool, probe& sample, results& values, std::size_t batch) {
    for (std::size_t i = 0; i < sample.count; ++i) {
        if (sample.returns) {
            if (values[i].get() != i) {
                throw std::runtime_error("incorrect ready result");
            }
        } else {
            pool.submit(1, [&sample, i]() -> rt::task<> {
                if (!i) {
                    sample.first_progress = bench_clock::now();
                }
                if (sample.processed++ != i) {
                    sample.in_order = false;
                }
                co_return;
            });
        }
    }
    const auto stats = rt::this_shard::transport();
    if ((sample.returns ? stats.remote_frees : stats.requests) != sample.count ||
        stats.signals != sample.count / batch) {
        throw std::runtime_error("incomplete backlog");
    }
    co_return;
}

void measure(rt::scheduler_options options, bool returns, std::size_t n, std::size_t ring) {
    probe sample(n, returns);
    auto done = sample.done.get_future();
    std::latch entered{1}, release{1};
    options.ring_capacity = ring;
    options.make_pollers = [&](std::size_t id) {
        std::vector<rt::poller> list;
        if (id == 1) {
            list.emplace_back([&](rt::poll_phase phase) noexcept { return sample.poll(phase); });
        }
        return list;
    };
    rt::scheduler pool(2, options);
    results values;
    if (returns) {
        values = pool.submit(1, [n] { return make_results(n); }).get();
    }
    // Block only to create the backlog. Start timing on the receiver after
    // release, with every request or return already visible to that shard.
    auto gate = pool.submit(1, [&]() -> rt::task<> {
        entered.count_down();
        release.wait();
        sample.start = bench_clock::now();
        co_return;
    });
    entered.wait();
    try {
        pool.submit(0, [&] { return publish(pool, sample, values, options.batch_size); }).get();
    } catch (...) {
        release.count_down();
        throw;
    }
    release.count_down();
    gate.get();
    if (done.wait_for(std::chrono::seconds(10)) != std::future_status::ready) {
        throw std::runtime_error("receiver made insufficient progress");
    }
    done.get();
    pool.shutdown();
    if (!sample.in_order) {
        throw std::runtime_error("remote requests arrived out of order");
    }
    auto elapsed = [&](timestamp end) {
        return std::chrono::duration_cast<ns>(end - sample.start).count();
    };
    std::cout << (returns ? "returns" : "requests") << ',' << n << ',' << ring << ','
              << sample.at_first_poll << ',' << elapsed(sample.first_poll) << ','
              << elapsed(sample.first_progress) << ',' << sample.max_gap.count() << ','
              << elapsed(sample.finish) << ',' << sample.deferrals << '\n';
}
} // namespace

int main(int argc, char** argv) try {
    rt::scheduler_options options;
    if (argc != 1 && argc != 3) {
        std::cerr << "Usage: okonomiyaki_backlog [SOURCE_CPU RECEIVER_CPU]\n";
        return 2;
    }
    for (int i = 1; i < argc; ++i) {
        std::string_view arg{argv[i]};
        const auto end = arg.data() + arg.size();
        auto [pos, error] = std::from_chars(arg.data(), end, options.cpus.emplace_back());
        if (error != std::errc{} || pos != end) {
            std::cerr << "Invalid CPU number\n";
            return 2;
        }
    }
    std::cout << "type,n,ring,at_first_poll,first_poll_ns,first_progress_ns,max_gap_ns,"
                 "drain_ns,remote_deferrals\n";
    for (std::size_t n : {1024, 8192, 65536}) {
        measure(options, false, n, 128);
        measure(options, true, n, 128);
    }
    measure(options, false, 65536, 8192);
    return 0;
} catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
}
