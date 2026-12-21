#include "local_bench.hpp"

#include <array>
#include <string_view>

namespace rt = okonomiyaki::runtime;

namespace {
using local_bench::bench_clock;
using local_bench::verify;
constexpr std::size_t window = 64;

rt::task<std::size_t> value(std::size_t id) {
    co_return id;
}

rt::task<> turns(std::size_t count) {
    for (std::size_t i = 0; i < count; ++i) {
        co_await rt::this_shard::yield();
    }
}

template <bool Queued>
rt::task<> nested(std::size_t count) {
    for (std::size_t i = 0; i < count; ++i) {
        if constexpr (Queued) {
            verify(co_await value(i).queued(), i);
        } else {
            verify(co_await value(i), i);
        }
    }
}

template <std::size_t... I>
auto children(std::size_t base, std::index_sequence<I...>) {
    return std::array{value(base + I)...};
}

rt::task<> groups(std::size_t count) {
    for (std::size_t base = 0; base < count; base += window) {
        auto tasks = children(base, std::make_index_sequence<window>{});
        auto values = co_await rt::when_all{std::move(tasks)};
        for (std::size_t i = 0; i < window; ++i) {
            verify(values[i], base + i);
        }
    }
}

rt::task<> submit(rt::scheduler& pool, std::size_t destination, std::size_t count) {
    std::array<rt::future<std::size_t>, window> pending;
    for (std::size_t base = 0; base < count; base += window) {
        for (std::size_t i = 0; i < window; ++i) {
            pending[i] = pool.submit(destination, [key = base + i] { return value(key); });
        }
        for (std::size_t i = 0; i < window; ++i) {
            verify(co_await std::move(pending[i]), base + i);
        }
    }
}

rt::task<> rotate(rt::scheduler& pool, std::size_t count) {
    std::array<rt::future<void>, window> pending;
    for (auto& task : pending) {
        task = pool.submit(0, [count] { return turns(count / window); });
    }
    for (auto& task : pending) {
        co_await std::move(task);
    }
}

// Each operation passes through two ordinary task factories before
// reaching the innermost coroutine.
rt::task<std::size_t> make_value(std::size_t id) {
    return value(id);
}

rt::task<std::size_t> middle(std::size_t id) {
    co_return co_await make_value(id);
}

rt::task<std::size_t> make_middle(std::size_t id) {
    return middle(id);
}

rt::task<> interleaved(std::size_t count) {
    for (std::size_t i = 0; i < count; ++i) {
        verify(co_await make_middle(i), i);
    }
}

void run(rt::scheduler& pool, std::string_view workload, std::size_t count) {
    if (workload == "yield_1") {
        pool.submit(0, [count] { return turns(count); }).get();
    } else if (workload == "yield_64") {
        pool.submit(0, [&pool, count] { return rotate(pool, count); }).get();
    } else if (workload == "nested") {
        pool.submit(0, [count] { return nested<false>(count); }).get();
    } else if (workload == "queued") {
        pool.submit(0, [count] { return nested<true>(count); }).get();
    } else if (workload == "interleaved") {
        pool.submit(0, [count] { return interleaved(count); }).get();
    } else if (workload == "when_all") {
        pool.submit(0, [count] { return groups(count); }).get();
    } else if (workload == "submit") {
        pool.submit(0, [&pool, count] { return submit(pool, 0, count); }).get();
    } else if (workload == "remote") {
        auto first = pool.submit(0, [&pool, count] { return submit(pool, 1, count / 2); });
        pool.submit(1, [&pool, count] { return submit(pool, 0, count / 2); }).get();
        first.get();
    } else {
        throw std::invalid_argument("unknown workload");
    }
}
} // namespace

int main(int argc, char** argv) try {
    if (argc != 5) {
        std::cerr << "Usage: okonomiyaki_coro_bench WORKLOAD OPERATIONS CPU0 CPU1\n";
        return 2;
    }
    const std::string_view workload = argv[1];
    const auto count = std::stoul(argv[2]);
    if (!count || count % (16 * window)) {
        throw std::invalid_argument("use a positive multiple of 1024 operations");
    }
    rt::scheduler_options options;
    options.cpus.push_back(static_cast<unsigned>(std::stoul(argv[3])));
    if (workload == "remote") {
        options.cpus.push_back(static_cast<unsigned>(std::stoul(argv[4])));
    }
    rt::scheduler pool{options.cpus.size(), options};
    // Each input line starts a separately warmed and timed run. The driver
    // can attach or detach between runs without changing the worker.
    std::cout << "ready\n" << std::flush;
    while (std::cin.get() == '\n') {
        run(pool, workload, count / 8);
        const auto start = bench_clock::now();
        run(pool, workload, count);
        const auto elapsed = bench_clock::now() - start;
        std::cout << std::chrono::duration_cast<std::chrono::nanoseconds>(elapsed).count() << '\n'
                  << std::flush;
    }
} catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
}
