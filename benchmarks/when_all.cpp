#include "local_bench.hpp"

#include <array>
#include <utility>

namespace rt = okonomiyaki::runtime;

namespace {
using local_bench::sample;
using local_bench::verify;
constexpr std::size_t count = 524'288;

enum class mode { loop, futures, tasks };

template <bool Yield>
rt::task<std::size_t> work(std::size_t key) {
    if constexpr (Yield) {
        co_await rt::this_shard::yield();
    }
    co_return key;
}

template <bool Yield, std::size_t... I>
auto make_batch(std::size_t base, std::index_sequence<I...>) {
    return std::array{work<Yield>(base + I)...};
}

// Compare identical work, result order and in-flight limits. The loop and
// Future join submit the same factories. Only the local join skips submit.
template <mode Mode, std::size_t N, bool Yield>
rt::task<> groups(rt::scheduler& pool) {
    for (std::size_t base = 0; base < count; base += N) {
        std::array<std::size_t, N> values;
        if constexpr (Mode == mode::tasks) {
            if constexpr (N == 2) {
                auto [a, b] = co_await rt::when_all{work<Yield>(base), work<Yield>(base + 1)};
                values = {a, b};
            } else {
                auto input = make_batch<Yield>(base, std::make_index_sequence<N>{});
                values = co_await rt::when_all{std::move(input)};
            }
        } else {
            std::array<rt::future<std::size_t>, N> pending;
            for (std::size_t i = 0; i < N; ++i) {
                pending[i] = pool.submit(0, [key = base + i] { return work<Yield>(key); });
            }
            if constexpr (Mode == mode::loop) {
                for (std::size_t i = 0; i < N; ++i) {
                    values[i] = co_await std::move(pending[i]);
                }
            } else if constexpr (N == 2) {
                auto [a, b] = co_await rt::when_all{std::move(pending[0]), std::move(pending[1])};
                values = {a, b};
            } else {
                values = co_await rt::when_all{std::move(pending)};
            }
        }
        for (std::size_t i = 0; i < N; ++i) {
            verify(values[i], base + i);
        }
    }
}

rt::task<> run(rt::scheduler& pool) {
    co_await groups<mode::tasks, 64, true>(pool);
    co_await groups<mode::loop, 64, true>(pool);
    co_await sample("loop_2", groups<mode::loop, 2, false>(pool), count);
    co_await sample("futures_2", groups<mode::futures, 2, false>(pool), count);
    co_await sample("tasks_2", groups<mode::tasks, 2, false>(pool), count);
    co_await sample("loop_64", groups<mode::loop, 64, false>(pool), count);
    co_await sample("futures_64", groups<mode::futures, 64, false>(pool), count);
    co_await sample("tasks_64", groups<mode::tasks, 64, false>(pool), count);
    co_await sample("loop_yield_64", groups<mode::loop, 64, true>(pool), count);
    co_await sample("futures_yield_64", groups<mode::futures, 64, true>(pool), count);
    co_await sample("tasks_yield_64", groups<mode::tasks, 64, true>(pool), count);
}
} // namespace

int main(int argc, char** argv) {
    return local_bench::measure(argc, argv, run);
}
