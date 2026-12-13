#include "call_steps.hpp"
#include "local_bench.hpp"

#include <array>

namespace rt = okonomiyaki::runtime;

namespace {
using local_bench::bench_clock;
using local_bench::sample;
using local_bench::verify;
constexpr std::size_t iterations = 1U << 20;
constexpr std::size_t seed = 7;

// Keep the control loop in an ordinary function, so the counter and the
// previous result can live in registers even in a coroutine benchmark.
#if defined(_MSC_VER)
__declspec(noinline)
#elif defined(__GNUC__)
__attribute__((noinline))
#endif
std::size_t call_chain(std::size_t count) {
    auto value = seed;
    for (std::size_t i = 0; i < count; ++i) {
        value = steps::call(value);
    }
    return value;
}

rt::task<> calls() {
    constexpr std::size_t count = 8 * iterations;
    verify(call_chain(count), seed + count);
    co_return;
}

template <auto Child>
rt::task<> children() {
    auto value = seed;
    for (std::size_t i = 0; i < iterations; ++i) {
        value = co_await Child(value);
    }
    verify(value, seed + iterations);
}

rt::task<> turns(std::size_t count) {
    auto value = seed;
    for (std::size_t i = 0; i < count; ++i) {
        co_await rt::this_shard::yield();
        ++value;
    }
    verify(value, seed + count);
}

rt::task<> round_robin(rt::scheduler& scheduler) {
    std::array<rt::future<void>, 64> tasks;
    for (auto& task : tasks) {
        task = scheduler.submit(0, turns(iterations / tasks.size()));
    }
    for (auto& task : tasks) {
        co_await std::move(task);
    }
}

// The previous runtime required submit for the same FIFO contract. The
// separate prebuilt_submit row always exercises that API on both builds.
template <bool QueueDirectly, class Task>
auto queue_child(rt::scheduler& scheduler, Task child) {
    if constexpr (QueueDirectly && requires { std::move(child).queued(); }) {
        return std::move(child).queued();
    } else {
        return scheduler.submit(0, std::move(child));
    }
}

template <bool QueueDirectly>
rt::task<> prebuilt(rt::scheduler& scheduler) {
    auto value = seed;
    for (std::size_t i = 0; i < iterations; ++i) {
        value = co_await queue_child<QueueDirectly>(scheduler, steps::child(value));
    }
    verify(value, seed + iterations);
}

rt::task<> submitted(rt::scheduler& scheduler) {
    auto value = seed;
    for (std::size_t i = 0; i < iterations; ++i) {
        value = co_await scheduler.submit(0, [value] { return steps::child(value); });
    }
    verify(value, seed + iterations);
}

rt::task<> run(rt::scheduler& scheduler) {
    const auto end = bench_clock::now() + std::chrono::milliseconds{50};
    do {
        co_await turns(65'536);
    } while (bench_clock::now() < end);
    co_await sample("function", calls(), 8 * iterations);
    co_await sample("child", children<steps::child>(), iterations);
    co_await sample("child_yield", children<steps::yielding_child>(), iterations);
    co_await sample("yield_1", turns(iterations), iterations);
    co_await sample("yield_64", round_robin(scheduler), iterations);
    co_await sample("submit_1", submitted(scheduler), iterations);
    co_await sample("prebuilt_submit", prebuilt<false>(scheduler), iterations);
    co_await sample("queued_child", prebuilt<true>(scheduler), iterations);
}
} // namespace

int main(int argc, char** argv) {
    return local_bench::measure(argc, argv, run);
}
