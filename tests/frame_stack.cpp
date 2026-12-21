#include <okonomiyaki/runtime/scheduler.hpp>

#include "check.hpp"

#include <array>
#include <barrier>
#include <cstdint>
#include <latch>
#include <limits>
#include <thread>
#include <vector>

namespace rt = okonomiyaki::runtime;

namespace {
using mode = rt::frame_stack_mode;
using rt::this_shard::frame_stats;
using rt::this_shard::memory_stats;
constexpr std::size_t page = okonomiyaki::memory::shard_resource::page_size;
constexpr std::size_t bytes = 4 * page;

rt::task<> noop() {
    co_return;
}

// Inspect the arena in the factory, before allocating the root frame.
rt::task<> empty_arena() {
    CHECK(memory_stats().used_bytes == 0);
    return noop();
}

struct alignas(128) slot {
    std::size_t value;
};

using path = std::array<std::uintptr_t, 10>;
rt::task<std::size_t> descend(path& addresses, std::size_t depth) {
    slot here{depth};
    addresses[depth] = reinterpret_cast<std::uintptr_t>(&here);
    CHECK(addresses[depth] % alignof(slot) == 0);
    if (depth + 1 < addresses.size()) {
        const auto child = co_await descend(addresses, depth + 1);
        CHECK(child == here.value + 1);
    } else {
        // Root and children share exactly one allocation, including padding.
        CHECK(memory_stats().used_bytes == bytes);
        CHECK(memory_stats().span_allocations == 1);
        const auto frames = frame_stats();
        CHECK(frames.stack_allocations == 1);
        CHECK(frames.stack_frames == addresses.size());
        CHECK(frames.requests == frames.stack_frames);
        for (int i = 0; i < 70; ++i) {
            co_await rt::this_shard::yield();
        }
    }
    co_return here.value;
}

rt::task<std::uintptr_t> probe(int value = 42) {
    const auto addr = reinterpret_cast<std::uintptr_t>(&value);
    co_await rt::this_shard::yield();
    CHECK(value == 42);
    co_return addr;
}

// Measure just creation. Other roots can run on this shard during any await.
auto checked_frame(bool stacked, const auto& factory, auto... args) {
    const auto before = frame_stats();
    auto work = factory(args...);
    const auto after = frame_stats();
    CHECK(after.requests == before.requests + 1);
    CHECK(after.stack_frames == before.stack_frames + stacked);
    return work;
}

rt::task<> check_children(bool stacked) {
    auto child = [=] {
        return checked_frame(stacked, probe, 42);
    };
    co_await child();
    co_await child().queued();
    co_await rt::when_all{child(), child()};
    co_await child();
}

void check_submit_modes(std::size_t stack_bytes, std::size_t ring_capacity) {
    rt::scheduler_options options;
    options.frame_stack_bytes = stack_bytes;
    options.ring_capacity = ring_capacity;
    rt::scheduler pool{2, options};
    const bool by_default = stack_bytes != 0;
    auto stacked = [] {
        return checked_frame(true, check_children, true);
    };
    auto pooled = [] {
        return checked_frame(false, check_children, false);
    };
    auto configured = [=] {
        return checked_frame(by_default, check_children, by_default);
    };

    auto mix = [&](bool parent) -> rt::task<> {
        for (std::size_t shard : {0U, 1U}) {
            auto a = pool.submit<mode::enabled>(shard, stacked);
            auto b = pool.submit<mode::disabled>(shard, pooled);
            auto c = pool.submit(shard, configured);
            co_await rt::when_all{std::move(a), std::move(b), std::move(c)};
            co_await checked_frame(parent, probe, 42);
        }
    };
    pool.submit<mode::enabled>(0, [&] { return checked_frame(true, mix, true); }).get();
    pool.submit<mode::disabled>(0, [&] { return checked_frame(false, mix, false); }).get();
    pool.submit<mode::scheduler_default>(0, configured).get();
    pool.submit<mode::enabled>(1, stacked).get();
    pool.submit<mode::disabled>(1, pooled).get();

    auto a =
        pool.submit_external_batch<mode::enabled>(0, 3, [=](std::size_t) { return stacked(); });
    auto b =
        pool.submit_external_batch<mode::disabled>(0, 3, [=](std::size_t) { return pooled(); });
    for (auto& f : a) {
        f.get();
    }
    for (auto& f : b) {
        f.get();
    }
}

void check_forced_stack_size() {
    auto used = []() -> rt::task<std::size_t> {
        co_return memory_stats().used_bytes;
    };
    for (auto [budget, configured, expected] : {std::array<std::size_t, 3>{page, 0, page},
                                                {16 * page, 0, 32 * 1024},
                                                {16 * page, 2 * page, 2 * page}}) {
        rt::scheduler_options options;
        options.memory_per_shard = budget;
        options.frame_stack_bytes = configured;
        options.frames_per_size = 0;
        rt::scheduler pool{1, options};
        CHECK(pool.submit<mode::enabled>(0, used).get() == expected);
        pool.submit<mode::disabled>(0, empty_arena).get();
    }
}

rt::task<> check_reuse() {
    const auto start = frame_stats();
    auto first = probe();
    auto second = probe();
    const auto middle = co_await std::move(second);
    CHECK(co_await probe().queued() == middle);
    const auto low = co_await std::move(first);
    CHECK(low < middle && middle - low < bytes);
    CHECK(co_await probe() == low);
    for (int i = 0; i < 128; ++i) {
        auto [a, b] = co_await rt::when_all{probe(), probe()};
        CHECK(a == low && b == middle);
    }
    CHECK(co_await probe() == low);
    const auto end = frame_stats();
    CHECK(end.stack_allocations == start.stack_allocations);
    CHECK(end.stack_frames - start.stack_frames == 261);
    CHECK(end.requests - start.requests == 261);
    CHECK(!end.cached);
}

rt::task<> check_parallel() {
    const auto low = co_await probe();
    // Only the group's own inputs occupy the parent stack. Both branches
    // can yield, queue grandchildren and join more children independently.
    const auto before = frame_stats();
    co_await rt::when_all{check_children(false), check_children(false)};
    CHECK(frame_stats().stack_frames == before.stack_frames + 2);
    CHECK(co_await probe() == low);
}

rt::task<> check_reclaim() {
    // Small pooled frames can leave empty pages in the arena's size classes.
    // Reclaim them under pressure and prove no group member is still live.
    const auto capacity = memory_stats().capacity_bytes;
    auto* arena = rt::this_shard::resource();
    auto* whole = arena->allocate(capacity);
    arena->deallocate(whole, capacity);
    CHECK(memory_stats().used_bytes == 0);
    return noop();
}

rt::task<> failure() {
    co_await rt::this_shard::yield();
    throw std::domain_error("child");
}

rt::task<> unwind() {
    const auto addr = co_await probe();
    for (int i = 0; i < 3; ++i) {
        try {
            if (i == 0) {
                co_await failure();
            } else if (i == 1) {
                co_await failure().queued();
            } else {
                co_await rt::when_all{failure(), probe()};
            }
            CHECK(false);
        } catch (const std::domain_error&) {
        }
        CHECK(co_await probe() == addr);
    }
}

// The first move extracts the result from the frame, the second writes over
// the job's chain. Both failures must release the stack exactly once.
struct throwing_result {
    int remaining;
    explicit throwing_result(int moves) : remaining(moves) {}
    throwing_result(throwing_result&& other) : remaining(other.remaining - 1) {
        if (!remaining) {
            throw std::range_error("result move");
        }
    }
};

rt::task<> use_whole_stack(std::size_t new_stacks) {
    // Force a first frame that fits only when the header starts at the base.
    using promise = rt::task<>::promise_type;
    constexpr auto size = bytes - rt::detail::frame_stack::overhead() - sizeof(std::uintptr_t);
    const auto before = frame_stats();
    auto* ptr = promise::operator new(size);
    CHECK(frame_stats().stack_frames == before.stack_frames + 1);
    CHECK(frame_stats().stack_allocations == before.stack_allocations + new_stacks);
    promise::operator delete(ptr, size);
    // These frames need no padding. The only per-frame overhead is one word.
    constexpr auto word = sizeof(std::uintptr_t);
    constexpr auto small = 9 * word;
    auto* first = promise::operator new(small);
    auto* second = promise::operator new(small);
    CHECK(static_cast<std::byte*>(first) + small + word == second);
    promise::operator delete(second, small);
    promise::operator delete(first, small);
    return noop();
}

void check_stack() {
    rt::scheduler_options options;
    options.frame_stack_bytes = bytes;
    options.frames_per_size = 0;
    rt::scheduler pool{1, options};
    path addresses;
    CHECK(pool.submit(0, [&] { return descend(addresses, 0); }).get() == 0);
    for (std::size_t i = 1; i < addresses.size(); ++i) {
        CHECK(addresses[i - 1] < addresses[i] && addresses[i] - addresses[0] < bytes);
    }
    pool.submit(0, empty_arena).get();
    pool.submit(0, [] { return use_whole_stack(1); }).get();
    pool.submit(0, check_reuse).get();
    pool.submit(0, unwind).get();
    pool.submit(0, empty_arena).get();
    for (int moves : {1, 2}) {
        expect_throw<std::range_error>([&] {
            pool.submit(0, [moves]() -> rt::task<throwing_result> { co_return moves; }).get();
        });
        pool.submit(0, empty_arena).get();
    }
    pool.submit(0, check_parallel).get();
    pool.submit(0, check_reclaim).get();
}

void check_padded_spare() {
    rt::scheduler_options options;
    options.frame_stack_bytes = bytes;
    rt::scheduler pool{1, options};
    auto reuse_spare = [] {
        using promise = rt::task<>::promise_type;
        const auto before = frame_stats();
        constexpr auto oversized = bytes + sizeof(std::uintptr_t);
        auto* ptr = promise::operator new(oversized);
        CHECK(frame_stats().stack_frames == before.stack_frames);
        promise::operator delete(ptr, oversized);
        // The oversized request must leave the spare available. Retry the
        // next frame without padding, using that same block.
        return use_whole_stack(0);
    };
    auto hold_first = [&]() -> rt::task<> {
        // Keep the first stack busy. The second stack has a 64-byte offset
        // and becomes the worker's spare when its root finishes.
        co_await pool.submit(0, noop);
        CHECK(frame_stats().stack_allocations == 2);
        co_await pool.submit(0, reuse_spare);
        co_await pool.submit(0, noop);
        CHECK(frame_stats().stack_allocations == 2);
    };
    pool.submit(0, hold_first).get();
}

template <std::size_t Alignment>
rt::task<std::uintptr_t> aligned_root() {
    // Make alignment part of the type so it is preserved in the coroutine frame.
    struct alignas(Alignment) payload {
        volatile unsigned char data[2 * Alignment];
    };
    payload here;
    here.data[0] = 42;
    const auto address = reinterpret_cast<std::uintptr_t>(&here);
    CHECK(address % Alignment == 0);
    co_await rt::this_shard::yield();
    co_await probe();
    CHECK(here.data[0] == 42);
    co_return address;
}

#ifdef OKONOMIYAKI_CLANG_ALIGNED_FRAMES
// Check the physical address, even if the compiler assumes the requested alignment.
std::uintptr_t observed_address(void* p) {
    volatile auto address = reinterpret_cast<std::uintptr_t>(p);
    return address;
}

rt::task<int> aligned_scalar(int seed) {
    alignas(128) int local = seed;
    const auto address = observed_address(&local);
    CHECK(address % 128 == 0);
    co_await rt::this_shard::yield();
    CHECK(observed_address(&local) == address);
    co_return local;
}

rt::task<> check_explicit_alignment() {
    CHECK(co_await aligned_scalar(1) == 1);
    auto child = aligned_scalar(2);
    CHECK(co_await std::move(child) == 2);
}

void check_scalar_alignment(std::size_t stack_bytes) {
    rt::scheduler_options options;
    options.frame_stack_bytes = stack_bytes;
    rt::scheduler pool{1, options};
    for (int i = 0; i < 2; ++i) {
        pool.submit(0, check_explicit_alignment).get();
    }
}
#endif

void check_cached_stack_alignment() {
    rt::scheduler_options options;
    options.frame_stack_bytes = bytes;
    rt::scheduler pool{1, options};
    auto check = [&](auto factory) {
        const auto first = pool.submit(0, factory).get();
        CHECK(pool.submit(0, factory).get() == first);
    };
    // Each new chain must align its frames from the empty stack's original top.
    for (int i = 0; i < 3; ++i) {
        check(aligned_root<8>);
        check(aligned_root<256>);
        check(aligned_root<64>);
    }
    pool.submit(0,
                [] {
                    CHECK(frame_stats().stack_allocations == 1);
                    return noop();
                })
        .get();
}

void check_oversized_root() {
    for (bool cached : {false, true}) {
        rt::scheduler_options options;
        options.frame_stack_bytes = page;
        options.frames_per_size = cached ? 1 : 0;
        rt::scheduler pool{1, options};
        pool.submit(0,
                    [&]() -> rt::task<> {
                        // Only the children fit. Even when the stack is empty, it
                        // belongs to this chain until the pooled root finishes.
                        volatile unsigned char data[2 * page];
                        for (auto& byte : data) {
                            byte = 21;
                        }
                        CHECK(frame_stats().stack_allocations == 0);
                        const auto first = co_await probe();
                        const auto other = co_await pool.submit(0, [] { return probe(); });
                        CHECK(other != first);
                        CHECK(co_await probe() == first);
                        CHECK(data[0] + data[sizeof(data) - 1] == 42);
                        CHECK(frame_stats().stack_frames == 3);
                        CHECK(frame_stats().stack_allocations == 2);
                    })
            .get();
    }
}

// Make a frame too large even for a completely empty stack.
rt::task<int> large() {
    volatile unsigned char data[2 * page];
    for (auto& byte : data) {
        byte = 21;
    }
    co_await rt::this_shard::yield();
    co_return data[0] + data[sizeof(data) - 1];
}

rt::task<> overflow() {
    const auto first = co_await probe();
    const auto before = frame_stats();
    CHECK(co_await large() == 42);
    const auto after = frame_stats();
    CHECK(after.requests == before.requests + 1 && after.stack_frames == before.stack_frames);
    CHECK(after.stack_allocations == before.stack_allocations);
    CHECK(co_await probe() == first);
    CHECK(memory_stats().used_bytes == page);
}

rt::task<> spill() {
    // Hold the frames below the high-water mark while the next frame
    // overflows. The old exact-size cache must still work for the spill.
    std::vector<rt::task<std::uintptr_t>> held;
    for (;;) {
        const auto before = frame_stats();
        auto next = probe();
        if (frame_stats().stack_frames == before.stack_frames) {
            break;
        }
        held.push_back(std::move(next));
        CHECK(held.size() < page / sizeof(void*));
    }
    CHECK(!held.empty());
    const auto full = frame_stats();
    CHECK(full.cached == 1);
    co_await probe();
    CHECK(frame_stats().hits == full.hits + 1);
    while (!held.empty()) {
        held.pop_back();
    }
    co_await probe();
    CHECK(frame_stats().stack_frames == full.stack_frames + 1);
    CHECK(frame_stats().stack_allocations == full.stack_allocations);
}

rt::task<> reclaim_spare() {
    CHECK(frame_stats().stack_allocations == 1);
    CHECK(memory_stats().used_bytes == page);
    auto* arena = rt::this_shard::resource();
    auto* whole = arena->allocate(page);
    arena->deallocate(whole, page);
    CHECK(memory_stats().used_bytes == 0);
    return noop();
}

// Use the sized hooks directly to force the alignment and arithmetic edges
// independently of the compiler's choice of coroutine layout.
rt::task<std::uintptr_t> check_alignment_limit() {
    using promise = rt::task<>::promise_type;
    constexpr auto size = page / 2;
    const auto before = frame_stats();
    // At this alignment the payload alone would reach the end of the stack.
    // Returning the empty stack makes room for the one-page fallback.
    auto* ptr = promise::operator new(size);
    CHECK(reinterpret_cast<std::uintptr_t>(ptr) % size == 0);
    CHECK(frame_stats().stack_frames == before.stack_frames);
    promise::operator delete(ptr, size);
    auto root = probe();
    expect_throw<std::bad_alloc>([] {
        constexpr auto max = std::numeric_limits<std::size_t>::max();
        (void)promise::operator new(max - sizeof(void*) + 1);
    });
    CHECK(frame_stats().stack_frames == before.stack_frames + 1);
    return root;
}

void check_pressure() {
    rt::scheduler_options options;
    options.memory_per_shard = options.frame_stack_bytes = page;
    auto make = [] {
        return probe();
    };
    // With space for the fallback, a failed first push leaves the spare
    // in the cache. Its next activation must still use the right offset.
    {
        auto roomy = options;
        roomy.memory_per_shard = 8 * page;
        rt::scheduler pool{1, roomy};
        const auto first = pool.submit(0, make).get();
        CHECK(pool.submit(0, check_alignment_limit).get() == first);
        CHECK(pool.submit(0, make).get() == first);
    }
    rt::scheduler pool{1, options};
    const auto first = pool.submit(0, make).get();
    CHECK(pool.submit(0, make).get() == first);
    pool.submit(0, reclaim_spare).get();

    // A suspended root owns the only page. A failed reservation must not
    // disturb it, and subsequent roots can reuse the page after it finishes.
    rt::promise<void> release;
    auto held = pool.submit(
        0, [gate = release.get_future()]() mutable -> rt::task<> { co_await std::move(gate); });
    expect_throw<std::bad_alloc>([&] { pool.submit(0, make).get(); });
    release.set_value();
    held.get();
    CHECK(pool.submit(0, make).get());
    pool.submit(0, check_alignment_limit).get();
}

void check_limits() {
    rt::scheduler_options options;
    options.memory_per_shard = 8 * page;
    for (auto invalid : {std::size_t{1}, options.memory_per_shard + 1}) {
        options.frame_stack_bytes = invalid;
        expect_throw<std::invalid_argument>([&] { rt::scheduler fails{1, options}; });
    }
    options.frame_stack_bytes = page;
    options.frames_per_size = 0;
    rt::scheduler pool{1, options};
    pool.submit(0, overflow).get();
    pool.submit(0, empty_arena).get();
    expect_throw<std::domain_error>([&] {
        pool.submit(0,
                    []() -> rt::task<> {
                        auto unused = probe();
                        throw std::domain_error("factory");
                    })
            .get();
    });
    pool.submit(0, empty_arena).get();

    // Three pages suffice for the large root alone. Do not reserve a fourth
    // for a stack that could never accommodate it.
    options.memory_per_shard = 3 * page;
    rt::scheduler oversize{1, options};
    CHECK(oversize.submit(0, large).get() == 42);
    oversize.submit(0, empty_arena).get();

    options.memory_per_shard = page;
    rt::scheduler tight{1, options};
    expect_throw<std::bad_alloc>([&] { tight.submit(0, overflow).get(); });
    tight.submit(0, empty_arena).get();
    CHECK(tight.submit(0, [] { return probe(); }).get());

    options.memory_per_shard = 8 * page;
    options.frames_per_size = 1;
    rt::scheduler cached{1, options};
    cached.submit(0, spill).get();
}

rt::task<int> independent(std::size_t shard) {
    CHECK(rt::this_shard::id() == shard);
    auto first = co_await probe();
    CHECK(co_await probe().queued() == first);
    co_return 42;
}

rt::task<> signal(std::latch& waiting) {
    co_await probe();
    waiting.count_down();
}

// Discard the Future and let the submitter finish while the new root waits.
void check_detached_root(std::size_t target, std::size_t ring_capacity = 128) {
    rt::scheduler_options options;
    options.frame_stack_bytes = bytes;
    options.frames_per_size = 0;
    options.ring_capacity = ring_capacity;
    rt::scheduler pool{2, options};
    rt::promise<void> started, release;
    auto gate = release.get_future();
    bool completed = false;
    auto background = [&]() -> rt::task<> {
        CHECK(rt::this_shard::id() == target);
        auto pending = probe();
        CHECK(frame_stats().stack_allocations == (target == 0 ? 2U : 1U));
        started.set_value();
        co_await std::move(gate);
        const auto address = co_await std::move(pending);
        CHECK(co_await probe().queued() == address);
        completed = true;
    };
    auto submitter = pool.submit(0, [&]() -> rt::task<std::size_t> {
        auto ready = started.get_future();
        pool.submit(target, background);
        co_await std::move(ready);
        co_return memory_stats().used_bytes;
    });
    const auto both = submitter.get();
    // The submitter's stack is free before the independent root resumes.
    pool.submit(0,
                [both] {
                    CHECK(memory_stats().used_bytes == both - bytes);
                    return noop();
                })
        .get();
    release.set_value();
    pool.shutdown();
    CHECK(completed);
}

void check_switches(std::size_t ring_capacity) {
    rt::scheduler_options options;
    options.frame_stack_bytes = bytes;
    options.ring_capacity = ring_capacity;
    options.future_reclaim_budget = 1;
    rt::scheduler pool{2, options};
    rt::promise<void> resume;
    std::latch waiting{1};
    auto movable = pool.submit<mode::disabled>(
                           0, []() -> rt::task<rt::task<int>> { co_return independent(1); })
                       .get();
    auto work = pool.submit(0, [&]() -> rt::task<> {
        const auto first = co_await probe();
        const auto allocations = frame_stats().stack_allocations;
        auto peer = pool.submit(0, [] { return independent(0); });
        auto remote = pool.submit(1, [] { return independent(1); });
        auto migrated = pool.submit(
            1, [&movable]() -> rt::task<int> { co_return co_await std::move(movable); });
        CHECK(co_await std::move(peer) == 42);
        CHECK(co_await std::move(remote) == 42);
        CHECK(co_await std::move(migrated) == 42);
        while (!rt::this_shard::transport().frames_reclaimed) {
            co_await rt::this_shard::yield();
        }
        CHECK(frame_stats().stack_allocations == allocations + 1);
        CHECK(co_await probe() == first);
        co_await rt::when_all{signal(waiting), resume.get_future()};
        CHECK(co_await probe() == first);
    });
    // Let the mixed group's local child finish before the external wakeup.
    waiting.wait();
    resume.set_value();
    work.get();
}

void check_pool_escape() {
    constexpr std::size_t count = 128;
    constexpr std::size_t threads = 4;
    std::vector<rt::task<int>> saved;
    rt::scheduler_options options;
    options.frame_stack_bytes = 16 * page;
    options.frames_per_size = 0;
    {
        rt::scheduler pool{1, options};
        pool.submit<mode::disabled>(0,
                                    [&]() -> rt::task<> {
                                        for (std::size_t i = 0; i < count; ++i) {
                                            saved.push_back(independent(0));
                                        }
                                        CHECK(frame_stats().stack_frames == 0);
                                        co_return;
                                    })
            .get();
    }
    // The old arena is still pinned. A new root must use the new scheduler.
    rt::scheduler next{1, options};
    CHECK(next.submit(0, [&]() -> rt::task<int> { co_return co_await std::move(saved.front()); })
              .get() == 42);
    next.submit(0, empty_arena).get();
    rt::scheduler ordinary{1};
    CHECK(ordinary.submit(0, [&]() -> rt::task<int> { co_return co_await std::move(saved.back()); })
              .get() == 42);
    saved.pop_back();
    std::barrier start{threads};
    std::vector<std::jthread> consumers;
    for (std::size_t k = 0; k < threads; ++k) {
        consumers.emplace_back([&, k] {
            start.arrive_and_wait();
            for (auto i = k + 1; i < saved.size(); i += threads) {
                auto work = std::move(saved[i]);
            }
        });
    }
}
} // namespace

int main() {
    for (auto stack_bytes : {std::size_t{0}, bytes}) {
#ifdef OKONOMIYAKI_CLANG_ALIGNED_FRAMES
        check_scalar_alignment(stack_bytes);
#endif
        check_submit_modes(stack_bytes, 128);
        check_submit_modes(stack_bytes, 0);
    }
    check_forced_stack_size();
    check_stack();
    check_padded_spare();
    check_cached_stack_alignment();
    check_oversized_root();
    check_pressure();
    check_limits();
    check_detached_root(0);
    check_detached_root(1);
    check_detached_root(1, 0);
    check_switches(128);
    check_switches(0);
    check_pool_escape();
}
