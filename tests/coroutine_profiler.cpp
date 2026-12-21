#include <okonomiyaki/runtime/scheduler.hpp>

#include "check.hpp"

#include <iostream>
#include <sys/mman.h>
#include <unistd.h>

namespace rt = okonomiyaki::runtime;

namespace {
bool done{};

// Keep the sampled loop in the named function even with -fno-inline.
[[gnu::always_inline]] inline bool finished() {
    return __atomic_load_n(&done, __ATOMIC_RELAXED);
}

// Give the test an identifiable native IP distinct from all the resume PCs.
[[gnu::noinline]] void hot_loop() {
    std::cout << "ready\n" << std::flush;
    while (!finished()) {
        __builtin_ia32_pause();
    }
}

// Keep both calls visible in optimized builds, including with omitted frame
// pointers. The checks after each call prevent sibling-call optimization.
[[gnu::noinline]] void native_inner() {
    hot_loop();
    CHECK(finished());
}

[[gnu::noinline]] void native_outer() {
    native_inner();
    CHECK(finished());
}

rt::task<> sample_leaf() {
    native_outer();
    co_return;
}

// Plain functions returning lazy tasks. They have already returned by the
// time sample_leaf runs, including when the scheduler delays the child.
rt::task<> caller_inner() {
    return sample_leaf();
}

struct factory {
    rt::task<> caller_outer() const { return caller_inner(); }
};

rt::task<> sample_middle() {
    auto child = factory{}.caller_outer();
    for (int i = 0; i < 70; ++i) {
        co_await rt::this_shard::yield();
    }
    co_await std::move(child).queued();
}

inline rt::task<> caller_middle() {
    return sample_middle();
}

rt::task<> sample_root() {
    co_await caller_middle();
}

rt::task<> sample_late() {
    co_await rt::when_all{caller_inner()};
}

rt::task<> sample_relay(rt::task<> child) {
    co_await std::move(child);
}

rt::task<> sample_handoff() {
    // The creator of the leaf is not its waiter. Never attribute caller_inner
    // to sample_relay, even though it now owns the leaf.
    co_await sample_relay(caller_inner());
}

rt::task<> sample_submit(rt::scheduler& pool) {
    co_await pool.submit(0, caller_inner);
}

rt::task<> sample_body() {
    std::cout << "ready\n" << std::flush;
    while (!finished()) {
        __builtin_ia32_pause();
    }
    co_return;
}

[[gnu::noinline]] void native_recurse(int levels) {
    if (levels == 1) {
        hot_loop();
    } else {
        native_recurse(levels - 1);
    }
    CHECK(finished());
}

rt::task<> sample_depth(int depth);

rt::task<> caller_depth(int levels, int child_depth) {
    auto child = levels == 1 ? sample_depth(child_depth) : caller_depth(levels - 1, child_depth);
    CHECK(!finished());
    return child;
}

rt::task<> sample_depth(int depth) {
    if (depth == 1) {
        native_recurse(63); // The interrupted hot loop is the 64th native frame.
    } else {
        co_await caller_depth(8, depth - 1);
    }
}

rt::task<> sample_excess() {
    // The first segment overflows. The next eight callers must survive.
    co_await caller_depth(9, 2);
}

rt::task<> sample_native() {
    native_recurse(64);
    co_return;
}

[[gnu::noinline]] void large_frame() {
    // Force the return PC outside the snapshot, even in optimized builds.
    volatile unsigned char bytes[32 * 1024];
    const auto index = static_cast<unsigned>(gettid()) % sizeof(bytes);
    bytes[index] = 42;
    hot_loop();
    CHECK(bytes[index] == 42);
}

rt::task<> sample_large() {
    large_frame();
    co_return;
}

rt::task<> caller_large() {
    return sample_large();
}

rt::task<> sample_limited() {
    // The stack snapshot cannot reach sample_large. Its creation trace
    // is independent of that snapshot and should still be visible.
    co_await caller_large();
}

rt::task<> unreadable_parent() {
    // Only the sampler tries to read this inaccessible page. A failed read
    // must discard the entire sample, including the valid first frame.
    constexpr auto size = OKONOMIYAKI_STACK_PAGE_SIZE;
    auto* memory = mmap(nullptr, size, PROT_NONE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    CHECK(memory != MAP_FAILED);
    auto* node = rt::detail::dispatcher.stack->current;
    node->parent = static_cast<rt::detail::ready_node*>(memory);
    hot_loop();
    node->parent = nullptr;
    CHECK(munmap(memory, size) == 0);
    co_return;
}

void phase(rt::scheduler& pool, auto factory) {
    __atomic_store_n(&done, false, __ATOMIC_RELAXED);
    auto result = pool.submit(0, std::move(factory));
    std::cin.get();
    __atomic_store_n(&done, true, __ATOMIC_RELAXED);
    result.get();
}
} // namespace

int main() {
    std::cin.tie(nullptr);
    rt::scheduler_options options;
    options.make_pollers = [](std::size_t) {
        // Burn CPU outside the coroutine while the second worker is running.
        std::vector<rt::poller> pollers;
        pollers.emplace_back([](rt::poll_phase phase) noexcept {
            return phase == rt::poll_phase::running ? rt::poll_result::idle
                                                    : rt::poll_result::drained;
        });
        return pollers;
    };
    rt::scheduler initial{1, options};
    phase(initial, sample_root);
    {
        rt::scheduler late{1};
        phase(late, sample_late);
    }
    phase(initial, [] { return sample_depth(64); });
    phase(initial, [] { return sample_depth(65); });
    phase(initial, unreadable_parent);
    phase(initial, sample_body);
    phase(initial, sample_native);
    phase(initial, sample_limited);
    phase(initial, sample_handoff);
    phase(initial, sample_excess);
    phase(initial, [&] { return sample_submit(initial); });
}
