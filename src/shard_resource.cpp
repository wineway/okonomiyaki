#include <okonomiyaki/memory/shard_resource.hpp>

#include <algorithm>
#include <cassert>
#include <cstdint>
#include <new>
#include <stdexcept>
#include <utility>

namespace okonomiyaki::memory {

namespace {
constexpr std::size_t span_order(std::size_t count) noexcept {
    assert(count);
    return static_cast<std::size_t>(std::bit_width(count) - 1);
}
} // namespace

// A free span stores its byte length at both ends. An occupied page stores
// the number of recycled blocks in the same word. The latter is always less
// than one page in bytes, so a neighbour can read the span length directly.
struct shard_resource::page {
    page* previous = nullptr;
    page* next = nullptr;
    // A bitmap fits all slots for blocks of 64 bytes or more. Small
    // blocks use the same word for the head of an intrusive list.
    union {
        free_block* recycled = nullptr;
        std::uint64_t bits;
    };
    std::size_t units = 0;

    static constexpr bool use_bitmap(std::size_t size) noexcept {
        return size >= page_size / std::numeric_limits<std::uint64_t>::digits;
    }

    std::size_t span_length() const noexcept { return units / page_size; }
    void mark_span(std::size_t count) noexcept {
        units = this[count - 1].units = count * page_size;
    }
    void resize_span(std::size_t old_count, std::size_t count) noexcept {
        assert(old_count == span_length() && span_order(old_count) == span_order(count));
        this[old_count - 1].units = 0;
        mark_span(count);
    }
    std::size_t& free_count() noexcept {
        assert(units < page_size);
        return units;
    }
};

shard_resource::shard_resource(std::size_t capacity, reclaimer reclaim)
    : stats_{capacity}, reclaim_(std::move(reclaim)) {
    if (!capacity || capacity % page_size) {
        throw std::invalid_argument("shard capacity must be a positive multiple of 4096");
    }
    if (capacity > std::numeric_limits<std::ptrdiff_t>::max()) {
        throw std::bad_alloc();
    }
    const auto count = capacity / page_size;
    // A sentinel at each end makes both boundary checks unconditional.
    pages_ = std::make_unique<page[]>(count + 2);
    data_ = static_cast<std::byte*>(::operator new(capacity, std::align_val_t{page_size}));
    for (std::size_t i = 0; i < capacity; i += page_size) {
        static_cast<volatile std::byte*>(data_)[i] = std::byte{};
    }
    insert(pages_.get() + 1, count);
}

shard_resource::pool::pool(shard_resource& arena) noexcept : arena_(arena), next_(arena.pools_) {
    arena.pools_ = this;
}

shard_resource::pool::~pool() {
    // The primary lists go away with their arena, even on constructor failure.
    if (this == &arena_.primary_) {
        return;
    }
    flush();
    auto** link = &arena_.pools_;
    while (*link != this) {
        link = &(*link)->next_;
    }
    *link = next_;
}

void shard_resource::pool::trim(std::size_t index, std::uint16_t keep) noexcept {
    // Only a partial trim can rely on cached_. A full flush walks all
    // three sources, whose combined count cannot exceed cache_limit.
    auto& space = fresh_[index];
    auto* head = heads_[index];
    assert(!keep || (held_[index] > cache_limit && cached_[index] > keep));
    const auto limit = keep ? cached_[index] - keep : cache_limit;
    std::size_t returned = 0;
    auto& blocks = returns_[index];
    while (blocks.count && returned < limit) {
        arena_.recycle(blocks.pop(), index);
        ++returned;
    }
    while (head && returned < limit) {
        auto* block = head;
        head = block->next;
        arena_.recycle(block, index);
        ++returned;
    }
    // Only a contiguous run has a page-aligned prefix. Give whole pages
    // back together and recycle any leftover slots one at a time.
    if (space.left > keep) {
        const auto size = min_size << index;
        const auto bytes = space.left * size;
        const auto excess = (space.left - keep) * size;
        const auto whole = space.bits ? 0 : excess - excess % page_size;
        if (whole) {
            arena_.free_large(space.cursor - bytes, whole);
            returned += whole / size;
            space.left -= static_cast<std::uint16_t>(whole / size);
        }
        while (space.left > keep) {
            arena_.recycle(space.pop(), index);
            ++returned;
        }
    }
    assert(returned <= held_[index] && (blocks.count || head || space.left) == (keep != 0));
    heads_[index] = head;
    held_[index] -= returned;
    cached_[index] = keep;
}

void shard_resource::pool::flush() noexcept {
    for (std::size_t i = 0; i < heads_.size(); ++i) {
        trim(i, 0);
    }
}

shard_resource::~shard_resource() {
    assert(pools_ == &primary_);
    ::operator delete(data_, std::align_val_t{page_size});
}

bool shard_resource::owns(const void* ptr) const noexcept {
    return reinterpret_cast<std::uintptr_t>(ptr) - reinterpret_cast<std::uintptr_t>(data_) <
           stats_.capacity_bytes;
}

void shard_resource::link(page*& head, page* item) noexcept {
    if (head) {
        head->previous = item;
    }
    item->next = head;
    item->previous = nullptr;
    head = item;
}

void shard_resource::unlink(page*& head, page* item) noexcept {
    if (item->previous) {
        item->previous->next = item->next;
    } else {
        head = item->next;
    }
    if (item->next) {
        item->next->previous = item->previous;
    }
}

std::byte* shard_resource::address(page* start) const noexcept {
    return data_ + static_cast<std::size_t>(start - pages_.get() - 1) * page_size;
}

shard_resource::page* shard_resource::descriptor(void* ptr) const noexcept {
    assert(owns(ptr));
    const auto offset = static_cast<std::size_t>(static_cast<std::byte*>(ptr) - data_);
    return pages_.get() + 1 + offset / page_size;
}

void shard_resource::insert(page* start, std::size_t count) noexcept {
    const auto order = span_order(count);
    start->mark_span(count);
    link(spans_[order], start);
    available_ |= std::size_t{1} << order;
}

void shard_resource::remove(page* start, std::size_t count, std::size_t order) noexcept {
    assert(start->span_length() == count && order == span_order(count));
    unlink(spans_[order], start);
    if (!spans_[order]) {
        available_ &= ~(std::size_t{1} << order);
    }
    start->units = start[count - 1].units = 0;
}

void shard_resource::release(page* start, std::size_t count) noexcept {
    stats_.used_bytes -= count * page_size;
    const auto right = start[count].span_length();
    if (const auto left = start[-1].span_length()) {
        start -= left;
        count += left;
        // Undo a tail allocation without relinking the unchanged bin.
        if (!right && span_order(left) == span_order(count)) {
            start->resize_span(left, count);
            return;
        }
        remove(start, left, span_order(left));
    }
    if (right) {
        remove(start + count, right, span_order(right));
        count += right;
    }
    insert(start, count);
}

// Skip empty orders. Usually the first span suffices. For an over-aligned
// request check the actual address and put both fragments back immediately.
shard_resource::page* shard_resource::find(std::size_t count, std::size_t alignment) noexcept {
    // Every entry in the first bin is an exact one-page fit.
    if (count == 1 && alignment <= page_size && spans_[0]) {
        auto* span = spans_[0];
        remove(span, 1, 0);
        return span;
    }
    auto mask = available_ & (~std::size_t{} << span_order(count));
    while (mask) {
        const auto order = static_cast<std::size_t>(std::countr_zero(mask));
        for (auto* span = spans_[order]; span; span = span->next) {
            std::size_t padding = 0;
            if (alignment > page_size) [[unlikely]] {
                padding = (-reinterpret_cast<std::uintptr_t>(address(span)) & (alignment - 1)) /
                          page_size;
            }
            const auto length = span->span_length();
            if (padding + count > length) [[unlikely]] {
                // Repeated aligned requests can leave a long list of gaps.
                // The highest bit is a lower bound on the largest span.
                // Skip this list only if a larger bin covers even the
                // worst padding. Otherwise a later gap may be the only fit.
                if (span->next && std::bit_floor(mask) >= count + (alignment - 1) / page_size) {
                    break;
                }
                continue;
            }
            // The lowest set bit is the minimum length for this bin. If
            // the remainder still fits it, carve the tail and keep the links.
            if (alignment <= page_size && length - count >= (mask & -mask)) {
                const auto remaining = length - count;
                span->resize_span(length, remaining);
                return span + remaining;
            }
            remove(span, length, order);
            if (padding) {
                insert(span, padding);
            }
            if (padding + count < length) {
                insert(span + padding + count, length - padding - count);
            }
            return span + padding;
        }
        mask &= mask - 1;
    }
    return nullptr;
}

void shard_resource::pool::return_stack::push(void* ptr) noexcept {
    if (const auto i = count++ % width) {
        top->items[i - 1] = ptr;
    } else {
        auto* part = ::new (ptr) segment;
        part->previous = top;
        top = part;
    }
}

void* shard_resource::pool::return_stack::pop() noexcept {
    assert(top && count);
    if (const auto i = --count % width) {
        return top->items[i - 1];
    }
    return std::exchange(top, top->previous);
}

void* shard_resource::pool::pop_or_refill(std::size_t index) {
    auto& blocks = returns_[index];
    if (blocks.count) {
        assert(cached_[index] >= blocks.count);
        --cached_[index];
        return blocks.pop();
    }
    return refill(index);
}

void shard_resource::pool::push_grouped(std::size_t index, void* ptr) noexcept {
    returns_[index].push(ptr);
    if (++cached_[index] > cache_limit) {
        trim(index, cache_limit / 2);
    }
}

// The hot list needs no page lookup. Transfer a batch to/from the page
// descriptors only when this cache runs dry, fills up or space is tight.
void* shard_resource::pool::refill(std::size_t index) {
    auto& partial = arena_.partial_[index];
    if (!partial && !arena_.available_) [[unlikely]] {
        // Another pool may hold the only remaining blocks of this size.
        arena_.reclaim();
    }

    // Refill only after exhausting all cached sources. Reestablish
    // the exact count if the pool crosses the cache limit.
    assert(!returns_[index].count && !heads_[index] && !fresh_[index].left);
    void* result;
    std::size_t count;
    const auto size = min_size << index;
    if (auto* p = partial) {
        unlink(partial, p);
        count = std::exchange(p->free_count(), 0);
        if (page::use_bitmap(size)) {
            auto& space = fresh_[index];
            assert(static_cast<std::size_t>(std::popcount(p->bits)) == count);
            space = {arena_.address(p), static_cast<std::uint16_t>(count),
                     static_cast<std::uint16_t>(size), p->bits};
            result = space.pop();
        } else {
            auto* head = p->recycled;
            heads_[index] = head->next;
            result = head;
        }
        p->recycled = nullptr;
    } else {
        if (!arena_.available_) {
            arena_.exhausted();
        }
        // Refill at most 16 KiB and never more than one cache of blocks.
        const auto batch_pages = std::min(std::size_t{4}, cache_limit * size / page_size);
        // Bit k of available_ indicates a span of at least 2^k pages.
        const auto pages = arena_.available_ >= batch_pages ? batch_pages : 1;
        auto* data = arena_.address(arena_.reserve(pages, page_size));
        const auto bytes = pages * page_size;
        count = bytes / size;
        auto& space = fresh_[index];
        space = {data + bytes, static_cast<std::uint16_t>(count), static_cast<std::uint16_t>(size)};
        result = space.pop();
    }
    assert(count && count <= cache_limit);
    cached_[index] = static_cast<std::uint16_t>(count - 1);
    ++refills_;
    held_[index] += count;
    return result;
}

void shard_resource::recycle(void* block, std::size_t index) noexcept {
    auto* p = descriptor(block);
    const auto size = min_size << index;
    auto& free = p->free_count();
    if (!free) {
        link(partial_[index], p);
        if (page::use_bitmap(size)) {
            p->bits = 0;
        }
    }
    if (page::use_bitmap(size)) {
        const auto offset = reinterpret_cast<std::uintptr_t>(block) % page_size;
        const auto bit = std::uint64_t{1} << (offset >> (std::countr_zero(min_size) + index));
        assert(!(p->bits & bit));
        p->bits |= bit;
    } else {
        p->recycled = ::new (block) free_block{p->recycled};
    }
    if (++free == ((page_size / min_size) >> index)) {
        unlink(partial_[index], p);
        p->recycled = nullptr;
        free = 0;
        release(p, 1);
    }
}

void shard_resource::reclaim() noexcept {
    if (reclaim_) {
        reclaim_();
    }
    for (auto* p = pools_; p; p = p->next_) {
        p->flush();
    }
}

[[noreturn]] void shard_resource::exhausted() {
    ++stats_.allocation_failures;
    throw std::bad_alloc();
}

shard_resource::page* shard_resource::reserve(std::size_t count, std::size_t alignment) {
    auto* span = find(count, alignment);
    if (!span) [[unlikely]] {
        reclaim();
        span = find(count, alignment);
        if (!span) {
            exhausted();
        }
    }
    ++stats_.span_allocations;
    stats_.used_bytes += count * page_size;
    stats_.peak_used_bytes = std::max(stats_.peak_used_bytes, stats_.used_bytes);
    return span;
}

void* shard_resource::pool::allocate_large(std::size_t bytes, std::size_t alignment) {
    if (bytes > arena_.stats_.capacity_bytes) {
        arena_.exhausted();
    }
    const auto count = (std::max(bytes, std::size_t{1}) + page_size - 1) / page_size;
    auto* block = arena_.address(arena_.reserve(count, alignment));
    ++refills_;
    return block;
}

void shard_resource::free_large(void* ptr, std::size_t bytes) noexcept {
    release(descriptor(ptr), (std::max(bytes, std::size_t{1}) + page_size - 1) / page_size);
}

} // namespace okonomiyaki::memory
