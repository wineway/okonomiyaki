#include "local_bench.hpp"

#include <vector>

namespace rt = okonomiyaki::runtime;

namespace {
using local_bench::bench_clock;
using local_bench::sample;
using local_bench::verify;
constexpr std::size_t jobs = 262'144;
constexpr std::size_t turns = 1'048'576;

rt::task<std::size_t> work(std::size_t id, std::size_t yields) {
    for (std::size_t i = 0; i < yields; ++i) {
        co_await rt::this_shard::yield();
    }
    co_return id;
}

rt::task<> nested(std::size_t yields) {
    for (std::size_t i = 0; i < jobs; ++i) {
        const auto result = co_await work(i, yields);
        verify(result, i);
    }
}

rt::task<> ready_future() {
    for (std::size_t i = 0; i < jobs; ++i) {
        rt::promise<std::size_t> source;
        auto result = source.get_future();
        source.set_value(i);
        const auto value = co_await std::move(result);
        verify(value, i);
    }
}

template <class Submit>
rt::task<> queued(Submit submit, std::size_t count, std::size_t window) {
    std::vector<rt::future<std::size_t>> pending;
    pending.reserve(window);
    for (std::size_t base = 0; base < count; base += window) {
        for (std::size_t i = 0; i < window; ++i) {
            pending.push_back(submit(base + i));
        }
        for (std::size_t i = 0; i < window; ++i) {
            const auto value = co_await std::move(pending[i]);
            verify(value, base + i);
        }
        pending.clear();
    }
}

rt::task<> run(rt::scheduler& scheduler) {
    const auto deadline = bench_clock::now() + std::chrono::milliseconds{50};
    do {
        co_await work(0, 65'536);
    } while (bench_clock::now() < deadline);

    auto submit = [&](std::size_t yields) {
        return [&, yields](std::size_t id) {
            return scheduler.submit(0, [id, yields] { return work(id, yields); });
        };
    };
    co_await sample("yield_1", queued(submit(turns), 1, 1), turns);
    co_await sample("yield_64", queued(submit(turns / 64), 64, 64), turns);
    co_await sample("nested", nested(0), jobs);
    co_await sample("nested_yield", nested(1), jobs);
    co_await sample("ready_future", ready_future(), jobs);
    co_await sample("submit_1", queued(submit(0), jobs, 1), jobs);
    co_await sample("submit_yield", queued(submit(1), jobs, 1), jobs);
    co_await sample("submit_64", queued(submit(0), jobs, 64), jobs);
    co_await sample("submit_512", queued(submit(0), jobs, 512), jobs);
    co_await sample("submit_yield_64", queued(submit(1), jobs, 64), jobs);
    auto prebuilt = [&](std::size_t id) {
        return scheduler.submit(0, work(id, 0));
    };
    co_await sample("prebuilt_1", queued(prebuilt, jobs, 1), jobs);
    co_await sample("prebuilt_64", queued(prebuilt, jobs, 64), jobs);
}
} // namespace

int main(int argc, char** argv) {
    return local_bench::measure(argc, argv, run);
}
