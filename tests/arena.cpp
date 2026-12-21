#include <okonomiyaki/runtime/scheduler.hpp>

#include "check.hpp"

#include <array>
#include <barrier>
#include <bit>
#include <cstdint>
#include <latch>
#include <limits>
#include <thread>
#include <vector>

namespace rt = okonomiyaki::runtime;
using rt::this_shard::memory_stats;
using rt::this_shard::resource;
using rt::this_shard::transport;
constexpr std::size_t capacity = 128 * 1024;
constexpr auto page = okonomiyaki::memory::shard_resource::page_size;

rt::task<int> answer() {
    co_await rt::this_shard::yield();
    co_return 42;
}

void check_startup() {
    expect_throw<std::logic_error>([] { (void)memory_stats(); });
    rt::scheduler_options options;
    for (std::size_t bytes : {0U, 4095U, 4097U}) {
        options.memory_per_shard = bytes;
        expect_throw<std::invalid_argument>([&] { rt::scheduler invalid{2, options}; });
    }
    options.memory_per_shard = std::size_t{1} << (std::numeric_limits<std::size_t>::digits - 1);
    expect_throw<std::bad_alloc>([&] { rt::scheduler invalid{2, options}; });

    constexpr std::size_t count = 4;
    std::array<std::uintptr_t, count> base{};
    options.memory_per_shard = capacity;
    options.make_pollers = [&](std::size_t id) {
        CHECK(memory_stats().capacity_bytes == capacity);
        CHECK(memory_stats().used_bytes == 0);
        auto* region = resource()->allocate(capacity);
        base[id] = reinterpret_cast<std::uintptr_t>(region);
        resource()->deallocate(region, capacity);
        return std::vector<rt::poller>{};
    };
    rt::scheduler scheduler{count, options};
    for (std::size_t i = 0; i < count; ++i) {
        CHECK(base[i]);
        for (std::size_t j = 0; j < i; ++j) {
            CHECK(base[i] + capacity <= base[j] || base[j] + capacity <= base[i]);
        }
        scheduler
            .submit(i,
                    [&, i]() -> rt::task<> {
                        CHECK(memory_stats().peak_used_bytes == capacity);
                        std::pmr::vector<int> values{resource()};
                        values.resize(2048);
                        const auto addr = reinterpret_cast<std::uintptr_t>(values.data());
                        CHECK(addr >= base[i] &&
                              addr + values.size() * sizeof(int) <= base[i] + capacity);
                        co_return;
                    })
            .get();
    }
}

// Reserve one page for the root stack. Even disabling individual caches
// cannot bypass the limit on the remaining arena capacity.
rt::task<> exhaust(rt::scheduler& scheduler, rt::future<void> release, std::latch& entered) {
    auto* region = resource()->allocate(capacity);
    expect_throw<std::bad_alloc>([] { (void)resource()->allocate(1); });
    expect_throw<std::bad_alloc>([] { rt::promise<int> state; });
    expect_throw<std::bad_alloc>([&] { scheduler.submit(0, answer); });
    expect_throw<std::bad_alloc>([&] { scheduler.submit(1, answer); });
    CHECK(memory_stats().allocation_failures == 4);
    entered.count_down();
    co_await std::move(release);
    resource()->deallocate(region, capacity);
    CHECK(memory_stats().used_bytes == page);
    CHECK(co_await scheduler.submit<rt::frame_stack_mode::disabled>(0, answer) == 42);
    CHECK(co_await scheduler.submit(1, answer) == 42);
}

rt::task<int> check_pressure() {
    // The factory can reclaim both caches before creating its root frame.
    CHECK(rt::this_shard::frame_stats().cached > 0);
    const auto bytes = memory_stats().capacity_bytes;
    auto* all = resource()->allocate(bytes);
    CHECK(rt::this_shard::frame_stats().cached == 0);
    resource()->deallocate(all, bytes);
    CHECK(memory_stats().used_bytes == 0);
    return answer();
}

void check_isolation(bool cached) {
    rt::scheduler_options options;
    options.memory_per_shard = capacity + page;
    options.frame_stack_bytes = page;
    options.pool_future_states = options.pool_remote_tasks = cached;
    options.frames_per_size = cached ? 64 : 0;
    rt::scheduler scheduler{2, options};
    rt::promise<void> release;
    std::latch entered{1};
    auto busy =
        scheduler.submit(0, [&] { return exhaust(scheduler, release.get_future(), entered); });
    entered.wait();
    // Factory creation on the exhausted shard fails through the Future.
    expect_throw<std::bad_alloc>([&] { scheduler.submit(0, answer).get(); });
    CHECK(scheduler.submit(1, answer).get() == 42);
    release.set_value();
    busy.get();
    if (cached) {
        CHECK(scheduler.submit(0, check_pressure).get() == 42);
    }
}

// The submitting root holds one page. Fill the other with queued factories.
// Their frames must only be created once the submitting root has completed.
void check_factory_capacity() {
    auto make = []() -> rt::task<int> {
        co_return 42;
    };
    using job = rt::detail::queued_job<decltype(make), int>;
    constexpr auto count = page / std::bit_ceil(sizeof(job));
    std::array<rt::future<int>, count> pending;
    rt::scheduler_options options;
    options.memory_per_shard = 2 * page;
    options.frame_stack_bytes = page;
    rt::scheduler scheduler{1, options};
    scheduler
        .submit(0,
                [&]() -> rt::task<> {
                    for (auto& result : pending) {
                        result = scheduler.submit(0, make);
                    }
                    CHECK(memory_stats().used_bytes == 2 * page);
                    expect_throw<std::bad_alloc>([&] { scheduler.submit(0, make); });
                    CHECK(rt::this_shard::frame_stats().requests == 1);
                    co_return;
                })
        .get();
    for (auto& result : pending) {
        CHECK(result.get() == 42);
    }
}

void check_migration(std::size_t ring_capacity) {
    rt::scheduler_options options;
    options.memory_per_shard = capacity;
    options.ring_capacity = ring_capacity;
    options.future_reclaim_budget = 1;
    rt::scheduler scheduler{2, options};
    auto result = scheduler.submit(0, [&]() -> rt::task<> {
        for (int i = 0; i < 64; ++i) {
            // Move a pooled child to the other shard, where the new root awaits it.
            auto remote = scheduler.submit(1, [child = answer()]() mutable -> rt::task<int> {
                co_return co_await std::move(child);
            });
            CHECK(co_await std::move(remote) == 42);
        }
        while (transport().frames_reclaimed < 64) {
            co_await rt::this_shard::yield();
        }
        CHECK(transport().frames_reclaimed == 64);
    });
    result.get();
    auto sent =
        scheduler.submit(1, []() -> rt::task<std::size_t> { co_return transport().remote_frees; })
            .get();
    CHECK(sent == (ring_capacity ? 64 : 0));
}

void check_late_returns() {
    constexpr std::size_t count = 1024;
    constexpr std::size_t threads = 4;
    std::vector<rt::task<int>> frames;
    std::vector<rt::future<int>> states;
    rt::scheduler_options options;
    options.pool_future_states = false;
    options.frames_per_size = 0;
    {
        rt::scheduler original{1, options};
        original
            .submit(0,
                    [&]() -> rt::task<> {
                        for (std::size_t i = 0; i < count; ++i) {
                            frames.push_back(answer());
                            rt::promise<int> source;
                            states.push_back(source.get_future());
                            source.set_value(42);
                        }
                        co_return;
                    })
            .get();
    }
    // A new scheduler has the same shard ids but distinct arena identities.
    {
        rt::scheduler next{2};
        CHECK(next.submit(1, [&]() -> rt::task<int> { co_return co_await std::move(frames[0]); })
                  .get() == 42);
        CHECK(next.submit(1, []() -> rt::task<std::size_t> { co_return transport().remote_frees; })
                  .get() == 0);
    }
    CHECK(states[0].get() == 42);
    std::barrier start{threads};
    std::vector<std::jthread> consumers;
    for (std::size_t k = 0; k < threads; ++k) {
        consumers.emplace_back([&, k] {
            start.arrive_and_wait();
            for (auto i = k + 1; i < count; i += threads) {
                auto work = std::move(frames[i]);
                CHECK(states[i].get() == 42);
            }
        });
    }
}

int main() {
    check_startup();
    check_isolation(true);
    check_isolation(false);
    check_factory_capacity();
    check_migration(128);
    check_migration(0);
    check_late_returns();
}
