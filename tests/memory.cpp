#include <okonomiyaki/memory/local_pool_resource.hpp>
#include <okonomiyaki/memory/shard_resource.hpp>

#include "check.hpp"

#include <algorithm>
#include <array>
#include <cstdint>
#include <cstring>
#include <limits>
#include <random>
#include <stdexcept>
#include <vector>

using okonomiyaki::memory::local_pool_resource;

class counting_resource final : public std::pmr::memory_resource {
public:
    std::size_t live = 0;

private:
    void* do_allocate(std::size_t bytes, std::size_t alignment) override {
        auto* ptr = std::pmr::new_delete_resource()->allocate(bytes, alignment);
        ++live;
        return ptr;
    }
    void do_deallocate(void* ptr, std::size_t bytes, std::size_t alignment) override {
        --live;
        std::pmr::new_delete_resource()->deallocate(ptr, bytes, alignment);
    }
    bool do_is_equal(const std::pmr::memory_resource& other) const noexcept override {
        return this == &other;
    }
};

void check_small_blocks() {
    counting_resource upstream;
    local_pool_resource pool{&upstream};
    std::vector<unsigned char*> blocks;
    for (std::size_t size = 0; size <= pool.max_pooled_size; ++size) {
        auto* ptr = static_cast<unsigned char*>(pool.allocate(size));
        CHECK(reinterpret_cast<std::uintptr_t>(ptr) % alignof(std::max_align_t) == 0);
        std::memset(ptr, static_cast<unsigned char>(size), size);
        blocks.push_back(ptr);
    }
    CHECK(upstream.live > 1);
    CHECK(upstream.live < blocks.size());
    for (std::size_t size = 0; size < blocks.size(); ++size) {
        for (std::size_t i = 0; i < size; ++i) {
            CHECK(blocks[size][i] == static_cast<unsigned char>(size));
        }
        pool.deallocate(blocks[size], size);
        auto* recycled = pool.allocate(size);
        CHECK(recycled == blocks[size]);
        pool.deallocate(recycled, size);
    }
    pool.release();
    CHECK(upstream.live == 0);
    std::pmr::vector<int> values{&pool};
    values.assign(64, 42);
    CHECK(values.back() == 42);
    CHECK(upstream.live == 1);
}

void check_upstream() {
    counting_resource upstream;
    {
        local_pool_resource pool{&upstream};
        auto* large = pool.allocate(pool.max_pooled_size + 1);
        auto* aligned = pool.allocate(64, 128);
        CHECK(reinterpret_cast<std::uintptr_t>(aligned) % 128 == 0);
        CHECK(upstream.live == 2);
        pool.deallocate(large, pool.max_pooled_size + 1);
        pool.deallocate(aligned, 64, 128);
        CHECK(upstream.live == 0);
        pool.deallocate(pool.allocate(1, 1), 1, 1);
        CHECK(upstream.live == 1);
        CHECK(pool != upstream);
    }
    CHECK(upstream.live == 0);
    local_pool_resource exhausted{std::pmr::null_memory_resource()};
    expect_throw<std::bad_alloc>([&] { (void)exhausted.allocate(1); });
    expect_throw<std::invalid_argument>([] { local_pool_resource invalid{nullptr}; });
}

using okonomiyaki::memory::shard_resource;

void check_arena() {
    constexpr auto page = shard_resource::page_size;
    constexpr auto capacity = 23 * page;
    expect_throw<std::invalid_argument>([] { shard_resource invalid{0}; });
    expect_throw<std::invalid_argument>([] { shard_resource invalid{page - 1}; });
    shard_resource arena{capacity};
    auto initial = arena.stats();
    CHECK(initial.capacity_bytes == capacity && initial.used_bytes == 0);
    auto* whole = arena.allocate(capacity);
    CHECK(arena.owns(whole) && !arena.owns(&arena));
    CHECK(!arena.owns(static_cast<std::byte*>(whole) + capacity));
    CHECK(arena.stats().used_bytes == capacity);
    expect_throw<std::bad_alloc>([&] { (void)arena.allocate(1); });
    arena.deallocate(whole, capacity);

    auto* left = arena.allocate(2 * page);
    auto* hole = arena.allocate(3 * page);
    auto* right = arena.allocate(18 * page);
    arena.deallocate(hole, 3 * page);
    expect_throw<std::bad_alloc>([&] { (void)arena.allocate(4 * page); });
    CHECK(arena.allocate(3 * page) == hole);
    arena.deallocate(right, 18 * page);
    arena.deallocate(left, 2 * page);
    arena.deallocate(hole, 3 * page);
    auto* aligned = arena.allocate(5 * page, 16 * page);
    CHECK(reinterpret_cast<std::uintptr_t>(aligned) % (16 * page) == 0);
    arena.deallocate(aligned, 5 * page, 16 * page);
    expect_throw<std::bad_alloc>(
        [&] { (void)arena.allocate(std::numeric_limits<std::size_t>::max()); });
    CHECK(arena.stats().allocation_failures == 3);
    CHECK(arena.allocate(capacity) == whole);
    arena.deallocate(whole, capacity);
    CHECK(arena.stats().used_bytes == 0);
    CHECK(arena.stats().peak_used_bytes == capacity);
}

void check_pool_pressure() {
    constexpr std::size_t page = shard_resource::page_size;
    shard_resource arena{page};
    shard_resource::pool a{arena};
    shard_resource::pool b{arena};
    // Three hot lists must be able to use the same partially occupied page.
    auto* first = a.allocate(64);
    auto* second = b.allocate(64);
    auto* third = arena.allocate(64);
    CHECK(first != second && first != third && second != third);
    a.deallocate(first, 64);
    b.deallocate(second, 64);
    expect_throw<std::bad_alloc>([&] { (void)arena.allocate(page); });
    arena.deallocate(third, 64);
    auto* whole = arena.allocate(page);
    arena.deallocate(whole, page);
    CHECK(arena.stats().used_bytes == 0);
}

void check_aligned_holes() {
    constexpr auto page = shard_resource::page_size;
    constexpr auto alignment = 8 * page;
    constexpr auto capacity = 64 * page;
    shard_resource arena{capacity};
    auto* whole = arena.allocate(capacity);
    const auto base = reinterpret_cast<std::uintptr_t>(whole);
    arena.deallocate(whole, capacity);

    std::array<void*, 64> pages{};
    for (std::size_t i = 0; i < pages.size(); ++i) {
        auto* p = arena.allocate(page);
        const auto slot = (reinterpret_cast<std::uintptr_t>(p) - base) / page;
        CHECK(slot < pages.size() && !pages[slot]);
        pages[slot] = p;
    }
    const auto aligned = (-base % alignment) / page;
    auto release = [&](std::size_t offset, std::size_t length) {
        for (std::size_t i = 0; i < length; ++i) {
            auto& p = pages[aligned + offset + i];
            CHECK(p);
            arena.deallocate(p, page);
            p = nullptr;
        }
    };

    // A fitting head should be used before splitting a larger span.
    release(3, 2);
    release(14, 2);
    release(0, 2);
    release(26, 16);
    auto* exact = arena.allocate(2 * page, alignment);
    CHECK(reinterpret_cast<std::uintptr_t>(exact) == base + aligned * page);
    auto* split = arena.allocate(2 * page, alignment);
    CHECK(reinterpret_cast<std::uintptr_t>(split) % alignment == 0);
    arena.deallocate(split, 2 * page, alignment);
    auto* large = arena.allocate(16 * page);
    arena.deallocate(exact, 2 * page, alignment);

    // Put an unsuitable span at the front of the two-page list. There
    // are also four- and eight-page holes, but neither can fit two pages
    // after padding. We must search past the head for the only valid fit.
    release(6, 2);
    release(9, 4);
    release(17, 8);
    CHECK(arena.allocate(2 * page, alignment) == exact);
    expect_throw<std::bad_alloc>([&] { (void)arena.allocate(2 * page, alignment); });
    arena.deallocate(exact, 2 * page, alignment);
    arena.deallocate(large, 16 * page);
    for (auto* p : pages) {
        if (p) {
            arena.deallocate(p, page);
        }
    }
    CHECK(arena.allocate(capacity) == whole);
    arena.deallocate(whole, capacity);
}

void check_partial_neighbours() {
    constexpr auto page = shard_resource::page_size;
    constexpr auto capacity = 3 * page;
    shard_resource arena{capacity};
    auto* whole = arena.allocate(capacity);
    const auto base = reinterpret_cast<std::uintptr_t>(whole);
    arena.deallocate(whole, capacity);
    using pool = shard_resource::pool;
    pool a{arena}, b{arena}, c{arena};
    std::array<void*, 3> blocks{};
    std::array<pool*, 3> owners{};
    for (auto* source : {&a, &b, &c}) {
        auto* block = source->allocate(64);
        const auto index = (reinterpret_cast<std::uintptr_t>(block) - base) / page;
        CHECK(index < 3 && !blocks[index]);
        blocks[index] = block;
        owners[index] = source;
    }
    // Flush three partially used pages. Neither neighbour's block count
    // may be interpreted as a span length when the middle page is freed.
    expect_throw<std::bad_alloc>([&] { (void)arena.allocate(page); });
    owners[1]->deallocate(blocks[1], 64);
    auto* middle = arena.allocate(page);
    CHECK(reinterpret_cast<std::uintptr_t>(middle) == base + page);
    arena.deallocate(middle, page);
    CHECK(arena.stats().used_bytes == 2 * page);
    expect_throw<std::bad_alloc>([&] { (void)arena.allocate(2 * page); });
    owners[0]->deallocate(blocks[0], 64);
    auto* pair = arena.allocate(2 * page);
    CHECK(pair == whole);
    arena.deallocate(pair, 2 * page);
    owners[2]->deallocate(blocks[2], 64);
    CHECK(arena.allocate(capacity) == whole);
    arena.deallocate(whole, capacity);
}

void check_unissued_blocks() {
    constexpr auto page = shard_resource::page_size;
    constexpr auto capacity = 8 * page;
    constexpr std::size_t size = 16;
    shard_resource arena{capacity};
    shard_resource::pool pool{arena};
    std::array<void*, 1025> live{};
    for (auto& ptr : live) {
        ptr = pool.allocate(size);
    }
    CHECK(pool.refills() == 2 && arena.stats().used_bytes == capacity);
    // 1023 unissued blocks plus one returned block still fit. The next
    // return trims both the list and the unused end of the second run.
    pool.deallocate(live[0], size);
    CHECK(arena.stats().used_bytes == capacity);
    pool.deallocate(live[1], size);
    CHECK(arena.stats().used_bytes == 7 * page);
    // Reuse the released page while exhausting the retained run. Neither
    // that page nor the first live block of the run may be handed out again.
    auto* guard = static_cast<unsigned char*>(arena.allocate(page));
    std::memset(guard, 0x5a, page);
    std::memset(live.back(), 0xa5, size);
    std::array<void*, 512> retained{};
    for (std::size_t i = 0; i < retained.size(); ++i) {
        retained[i] = pool.allocate(size);
        std::memcpy(retained[i], &i, sizeof(i));
    }
    CHECK(pool.refills() == 2);
    for (std::size_t i = 0; i < retained.size(); ++i) {
        CHECK(std::memcmp(retained[i], &i, sizeof(i)) == 0);
        pool.deallocate(retained[i], size);
    }
    for (std::size_t i = 0; i < page; ++i) {
        CHECK(guard[i] == 0x5a);
    }
    CHECK(*static_cast<unsigned char*>(live.back()) == 0xa5);
    arena.deallocate(guard, page);

    // The first block of the second run must keep its own page alive.
    expect_throw<std::bad_alloc>([&] { (void)arena.allocate(capacity); });
    CHECK(arena.stats().used_bytes == 5 * page);
    for (std::size_t i = 2; i < live.size(); ++i) {
        pool.deallocate(live[i], size);
    }
    auto* all = arena.allocate(capacity);
    arena.deallocate(all, capacity);
    CHECK(arena.stats().used_bytes == 0);
}

void check_size_classes() {
    constexpr auto page = shard_resource::page_size;
    shard_resource arena{page};
    shard_resource::pool pool{arena};
    for (std::size_t size = alignof(std::max_align_t); size <= page / 2; size *= 2) {
        const auto before = pool.refills();
        auto* block = pool.allocate(size, 1);
        CHECK(reinterpret_cast<std::uintptr_t>(block) % size == 0);
        pool.deallocate(block, size, 1);

        // Exercise every byte index through PMR. The concrete pool and
        // the virtual entry points must select the very same list.
        const auto first = size == alignof(std::max_align_t) ? 0 : size / 2 + 1;
        std::pmr::memory_resource& resource = pool;
        for (auto bytes = first; bytes <= size; ++bytes) {
            CHECK(resource.allocate(bytes, 1) == block);
            pool.deallocate(block, bytes, 1);
            CHECK(pool.allocate(bytes, 1) == block);
            resource.deallocate(block, bytes, 1);
        }
        CHECK(pool.allocate(0, size) == block);
        pool.deallocate(block, 0, size);
        CHECK(pool.refills() == before + 1);
    }
}

template <std::size_t Pages>
void check_cache_limit() {
    constexpr std::size_t size = 64;
    constexpr std::size_t limit = 1024;
    constexpr std::size_t capacity = Pages * shard_resource::page_size;
    shard_resource arena{capacity};
    shard_resource::pool pool{arena};
    std::array<void*, capacity / size> blocks{};

    // Warm an exactly full cache, then consume it and cross the limit in
    // the next refill. Only the blocks still on the list may be trimmed.
    for (std::size_t i = 0; i < limit; ++i) {
        blocks[i] = pool.allocate(size);
    }
    for (std::size_t i = 0; i < limit; ++i) {
        pool.deallocate(blocks[i], size);
    }
    const auto refills = pool.refills();
    for (std::size_t i = 0; i < blocks.size(); ++i) {
        if (i == limit) {
            CHECK(pool.refills() == refills);
        }
        blocks[i] = pool.allocate(size);
        std::memset(blocks[i], static_cast<unsigned char>(i), size);
    }
    CHECK(pool.refills() > refills);
    for (std::size_t i = 0; i < limit; ++i) {
        pool.deallocate(blocks[i], size);
    }
    for (std::size_t i = 0; i < 2 * limit; ++i) {
        auto* p = pool.allocate(size);
        pool.deallocate(p, size);
    }
    CHECK(arena.stats().used_bytes == capacity);
    pool.deallocate(blocks[limit], size);
    CHECK(arena.stats().used_bytes == capacity - (limit / 2) * size);

    // Flush the remaining free list under pressure and leave one partially
    // occupied page available to a different pool.
    expect_throw<std::bad_alloc>([&] { (void)arena.allocate(capacity); });
    CHECK(arena.stats().used_bytes == capacity - limit * size);
    auto* recycled = arena.allocate(size);
    CHECK(recycled == blocks[limit]);
    arena.deallocate(recycled, size);
    for (std::size_t i = limit + 1; i < blocks.size(); ++i) {
        auto* data = static_cast<unsigned char*>(blocks[i]);
        for (std::size_t j = 0; j < size; ++j) {
            CHECK(data[j] == static_cast<unsigned char>(i));
        }
        pool.deallocate(data, size);
    }
    auto* all = arena.allocate(capacity);
    arena.deallocate(all, capacity);
    CHECK(arena.stats().used_bytes == 0);
}

// Cross the cache limit in both directions. A partial trim may leave
// cached blocks in a pool that no longer needs exact free counts.
void check_burst_reuse(std::size_t size, std::size_t count) {
    const auto capacity = size * count;
    shard_resource arena{capacity};
    shard_resource::pool a{arena}, b{arena};
    auto* all = arena.allocate(capacity);
    const auto base = reinterpret_cast<std::uintptr_t>(all);
    arena.deallocate(all, capacity);
    std::vector<void*> slots(count);
    auto acquire = [&](shard_resource::pool& pool) {
        auto* block = pool.allocate(size);
        const auto offset = reinterpret_cast<std::uintptr_t>(block) - base;
        CHECK(offset < capacity && offset % size == 0);
        const auto i = offset / size;
        CHECK(!slots[i]);
        slots[i] = block;
        std::memset(block, static_cast<unsigned char>(i), size);
    };
    auto release = [&](shard_resource::pool& pool, std::size_t i) {
        auto* block = static_cast<unsigned char*>(slots[i]);
        CHECK(block);
        for (std::size_t j = 0; j < size; ++j) {
            CHECK(block[j] == static_cast<unsigned char>(i));
        }
        pool.deallocate(block, size);
        slots[i] = nullptr;
    };

    std::vector<std::size_t> order;
    for (std::size_t i = 0; i < count; ++i) {
        acquire(a);
        order.push_back(i);
    }
    std::shuffle(order.begin(), order.end(), std::minstd_rand{489});
    for (std::size_t i = 0; i < 1056; ++i) {
        release(a, order[i]);
    }
    const auto refills = a.refills();
    for (std::size_t i = 0; i < 512 + 31; ++i) {
        acquire(a);
    }
    CHECK(a.refills() == refills);
    for (std::size_t i = 0; i < 513; ++i) {
        acquire(a);
    }

    // Make alternate slots, including the highest bit of every bitmap,
    // available to a different pool. Force a flush partway through a refill.
    for (std::size_t i = 1; i < count; i += 2) {
        release(a, i);
    }
    expect_throw<std::bad_alloc>([&] { (void)arena.allocate(capacity); });
    acquire(b);
    expect_throw<std::bad_alloc>([&] { (void)arena.allocate(capacity); });
    for (std::size_t i = 1; i < count / 2; ++i) {
        acquire(b);
    }
    for (auto i : order) {
        release(i % 2 ? b : a, i);
    }
    all = arena.allocate(capacity);
    arena.deallocate(all, capacity);
    CHECK(arena.stats().used_bytes == 0);
}

void check_mixed_sizes(bool multiple_pools) {
    constexpr auto capacity = 256 * shard_resource::page_size;
    shard_resource arena{capacity};
    shard_resource::pool a{arena}, b{arena};
    std::array<std::pmr::memory_resource*, 3> pools{&arena, &a, &b};
    struct allocation {
        std::pmr::memory_resource* owner;
        unsigned char* ptr;
        std::size_t size;
        std::size_t alignment;
        unsigned char tag;

        void release() const {
            for (std::size_t j = 0; j < size; ++j) {
                CHECK(ptr[j] == tag);
            }
            owner->deallocate(ptr, size, alignment);
        }
    };
    std::minstd_rand random(243);
    std::vector<allocation> live;
    for (std::size_t i = 0; i < 16000; ++i) {
        if (!live.empty() && random() % 2) {
            auto& block = live[random() % live.size()];
            block.release();
            block = live.back();
            live.pop_back();
            continue;
        }
        const std::size_t size = random() % (1UL << (random() % 16));
        const std::size_t alignment = 1UL << (random() % 16);
        try {
            auto* owner = pools[multiple_pools ? i % pools.size() : 0];
            auto* ptr = static_cast<unsigned char*>(owner->allocate(size, alignment));
            CHECK(arena.owns(ptr));
            CHECK(reinterpret_cast<std::uintptr_t>(ptr) % alignment == 0);
            const auto tag = static_cast<unsigned char>(random());
            std::memset(ptr, tag, size);
            live.push_back({owner, ptr, size, alignment, tag});
        } catch (const std::bad_alloc&) {
            CHECK(!live.empty());
        }
    }
    for (auto block : live) {
        block.release();
    }
    // Retained slabs and alignment gaps must be reusable across all sizes.
    auto* all = arena.allocate(capacity);
    arena.deallocate(all, capacity);
    CHECK(arena.stats().used_bytes == 0);
}

int main() {
    check_small_blocks();
    check_upstream();
    check_arena();
    check_pool_pressure();
    check_aligned_holes();
    check_partial_neighbours();
    check_unissued_blocks();
    check_size_classes();
    check_cache_limit<20>(); // Trimming brings the pool back below the limit.
    check_cache_limit<36>(); // Trimming leaves more than 1024 live blocks.
    for (std::size_t size = 32; size <= 2048; size *= 2) {
        check_burst_reuse(size, 1280);
        check_burst_reuse(size, 2304);
    }
    check_mixed_sizes(false);
    check_mixed_sizes(true);
}
