#pragma once

#include <okonomiyaki/memory/detail/size_class.hpp>

#include <algorithm>
#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <limits>
#include <memory>
#include <memory_resource>
#include <new>

namespace okonomiyaki::memory {

struct arena_stats {
    std::size_t capacity_bytes = 0;
    std::size_t used_bytes = 0;
    std::size_t peak_used_bytes = 0;
    std::size_t span_allocations = 0;
    std::size_t allocation_failures = 0;
};

// Single owner, fixed capacity. Construction allocates and first-touches the
// entire arena and its page descriptors. No upstream calls after construction.
class shard_resource final : public std::pmr::memory_resource {
public:
    static constexpr std::size_t page_size = 4096;

    // Invoked only on pressure, before trimming the private lists. The
    // callback can release cached blocks but must not allocate from this arena.
    using reclaimer = std::move_only_function<void() noexcept>;
    explicit shard_resource(std::size_t capacity, reclaimer reclaim = {});
    ~shard_resource() override;
    shard_resource(const shard_resource&) = delete;
    shard_resource& operator=(const shard_resource&) = delete;

    [[nodiscard]] arena_stats stats() const noexcept { return stats_; }
    [[nodiscard]] bool owns(const void* ptr) const noexcept;

private:
    struct page;
    struct free_block {
        free_block* next;
    };
    static constexpr std::size_t min_size = detail::min_block_size;
    static constexpr std::size_t max_small = page_size / 2;
    static_assert(sizeof(free_block) <= min_size && min_size <= max_small);
    static constexpr std::size_t cache_limit = 1024;
    static_assert(cache_limit < std::numeric_limits<std::uint16_t>::max());
    static_assert(cache_limit >= page_size / min_size);
    static constexpr auto classes = std::bit_width(max_small / min_size);
    static constexpr auto orders = std::numeric_limits<std::size_t>::digits;

public:
    // Optional separate hot lists for a particular workload. All pools on an
    // arena are confined to its owner and participate in pressure reclamation.
    // Destroy the clients before the pool and the pool before the arena.
    class pool final : public std::pmr::memory_resource {
        friend class shard_resource;
        // Use a descending cursor for contiguous runs and a bitmap for
        // sparse slots in a page. Neither requires writes to each slot.
        struct run {
            std::byte* cursor = nullptr; // Run end or partial page base.
            std::uint16_t left = 0;
            std::uint16_t stride = 0;
            std::uint64_t bits = 0;

            std::byte* pop() noexcept {
                --left;
                if (bits) {
                    const auto slot = std::countr_zero(bits);
                    bits &= bits - 1;
                    return cursor + slot * stride;
                }
                cursor -= stride;
                return cursor;
            }
        };

        // For bursts of larger blocks, use one returned block to hold a
        // group of addresses. Pop that block last so the addresses remain
        // valid. No separate allocation or write to every payload.
        struct return_stack {
            static constexpr std::size_t width = 32;
            struct segment {
                segment* previous;
                void* items[width - 1];
            };
            static_assert(sizeof(segment) <= max_small);
            segment* top = nullptr;
            std::size_t count = 0;

            void push(void* ptr) noexcept;
            void* pop() noexcept;
        };

        // held_ includes live, returned and unissued blocks. Only a refill
        // can increase it. Above the limit cached_ tracks all three free
        // sources. At or below it, ordinary list operations skip counting.
        // cached_ still covers any remaining run and grouped returns.
        std::array<free_block*, classes> heads_{};
        std::array<std::size_t, classes> held_{};
        std::array<std::uint16_t, classes> cached_{};
        std::array<run, classes> fresh_{};
        std::array<return_stack, classes> returns_{};
        shard_resource& arena_;
        pool* next_;
        std::size_t refills_ = 0;

        static constexpr std::size_t size_class(std::size_t size) noexcept {
            static_assert(max_small < detail::size_classes.size());
            return detail::size_classes[size];
        }
        void* pop_or_refill(std::size_t index);
        void push_grouped(std::size_t index, void* ptr) noexcept;
        void* refill(std::size_t index);
        void* allocate_large(std::size_t bytes, std::size_t alignment);
        void trim(std::size_t index, std::uint16_t keep) noexcept;

        void* do_allocate(std::size_t bytes, std::size_t alignment) override {
            const auto size = std::max(bytes, alignment);
            if (size > max_small) [[unlikely]] {
                return allocate_large(bytes, alignment);
            }
            const auto index = size_class(size);
            auto* block = heads_[index];
            if (!block) [[unlikely]] {
                auto& space = fresh_[index];
                if (!space.left) [[unlikely]] {
                    return pop_or_refill(index);
                }
                // A run and grouped returns may both have blocks left.
                --cached_[index];
                return space.pop();
            }
            heads_[index] = block->next;
            if (held_[index] > cache_limit) [[unlikely]] {
                --cached_[index];
            }
            return block;
        }
        void do_deallocate(void* ptr, std::size_t bytes, std::size_t alignment) noexcept override {
            const auto size = std::max(bytes, alignment);
            if (size > max_small) [[unlikely]] {
                arena_.free_large(ptr, bytes);
                return;
            }
            const auto index = size_class(size);
            auto*& head = heads_[index];
            if (held_[index] > cache_limit) [[unlikely]] {
                constexpr auto first_grouped = detail::size_classes[sizeof(return_stack::segment)];
                if (index >= first_grouped) {
                    return push_grouped(index, ptr);
                }
                head = ::new (ptr) free_block{head};
                if (++cached_[index] > cache_limit) {
                    trim(index, cache_limit / 2);
                }
                return;
            }
            head = ::new (ptr) free_block{head};
        }
        bool do_is_equal(const std::pmr::memory_resource& other) const noexcept override {
            return this == &other;
        }
        void flush() noexcept;

    public:
        explicit pool(shard_resource& arena) noexcept;
        ~pool() override;
        pool(const pool&) = delete;
        pool& operator=(const pool&) = delete;
        // Concrete callers (e.g. a fixed-size Future state) can inline the
        // size class lookup even when the PMR wrapper cannot be devirtualized.
        // Keep the same defaults and implicit object creation as PMR.
        [[nodiscard]] void* allocate(std::size_t bytes, std::size_t alignment = min_size) {
            return ::operator new(bytes, do_allocate(bytes, alignment));
        }

        void deallocate(void* block, std::size_t bytes, std::size_t alignment = min_size) noexcept {
            do_deallocate(block, bytes, alignment);
        }

        [[nodiscard]] std::size_t refills() const noexcept { return refills_; }
    };

private:
    static void link(page*& head, page* item) noexcept;
    static void unlink(page*& head, page* item) noexcept;
    std::byte* address(page* start) const noexcept;
    page* descriptor(void* ptr) const noexcept;
    void insert(page* start, std::size_t count) noexcept;
    void remove(page* start, std::size_t count, std::size_t order) noexcept;
    void release(page* start, std::size_t count) noexcept;
    page* find(std::size_t count, std::size_t alignment) noexcept;
    page* reserve(std::size_t count, std::size_t alignment);
    void recycle(void* block, std::size_t index) noexcept;
    void reclaim() noexcept;
    void free_large(void* ptr, std::size_t bytes) noexcept;
    [[noreturn]] void exhausted();

    void* do_allocate(std::size_t bytes, std::size_t alignment) override {
        return primary_.do_allocate(bytes, alignment);
    }
    void do_deallocate(void* ptr, std::size_t bytes, std::size_t alignment) noexcept override {
        primary_.do_deallocate(ptr, bytes, alignment);
    }
    bool do_is_equal(const std::pmr::memory_resource& other) const noexcept override {
        return this == &other;
    }

    // Keep the primary heads close to the resource pointer. The span
    // tables are only needed on refill, trim or a large request.
    pool* pools_ = nullptr;
    pool primary_{*this};
    std::array<page*, classes> partial_{};
    std::array<page*, orders> spans_{};
    std::size_t available_ = 0;
    arena_stats stats_;
    std::unique_ptr<page[]> pages_;
    std::byte* data_;
    reclaimer reclaim_;
};

} // namespace okonomiyaki::memory
