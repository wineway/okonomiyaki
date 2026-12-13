#pragma once

#include <okonomiyaki/memory/local_pool_resource.hpp>
#include <okonomiyaki/runtime/detail/worker.hpp>

#include <atomic>

namespace okonomiyaki::runtime::detail {

struct returned_block {
    returned_block* next;
    std::size_t bytes;
    std::size_t alignment;
};

// While attached, only the allocating shard touches the pool and live count.
// Foreign frees reuse the state itself as a message, without allocating.
class future_pool final {
    const std::size_t home_;
    memory::local_pool_resource pool_{std::pmr::new_delete_resource()};
    std::size_t allocations_ = 0;
    std::size_t live_ = 0;
    // One owner-local check per scheduler turn, independent of the number
    // of return sources. Only accept() and reclaim() change the private lists.
    bool deferred_ = false;
    bool prefer_external_ = true;
    intrusive_queue<returned_block> peers_;
    returned_block* external_ = nullptr;
    const std::size_t budget_;
    std::size_t reclaimed_ = 0;

    // The sentinel offers exclusive ownership to the next late return.
    // Any other value means there is an owner accepting concurrent pushes.
    static inline constinit returned_block unowned_{};
    static_assert(std::atomic<returned_block*>::is_always_lock_free);
    alignas(64) std::atomic<returned_block*> returned_{nullptr};

    void recycle(void* block, std::size_t bytes, std::size_t alignment) noexcept {
        pool_.deallocate(block, bytes, alignment);
        --live_;
    }

    bool return_to_owner(returned_block& item) noexcept;
    void retire() noexcept;
    void return_foreign(void* block, std::size_t bytes, std::size_t alignment) noexcept;

public:
    future_pool(std::size_t home, std::size_t budget) noexcept : home_(home), budget_(budget) {}

    // Only the owner touches the backlog, including batches delivered by SPSC.
    void accept(intrusive_queue<returned_block> batch) noexcept {
        peers_.append(batch);
        deferred_ = true;
    }
    bool has_backlog() const noexcept { return deferred_; }
    void reclaim() noexcept;

    template <class State>
    void* allocate() {
        static_assert(sizeof(State) >= sizeof(returned_block));
        static_assert(alignof(State) >= alignof(returned_block));
        if (returned_.load(std::memory_order_relaxed) || has_backlog()) [[unlikely]] {
            reclaim();
        }
        auto* block = pool_.allocate(sizeof(State), alignof(State));
        ++live_;
        ++allocations_;
        return block;
    }

    template <class State>
    void deallocate(State* block) noexcept {
        if (future_resource() == this) [[likely]] {
            recycle(block, sizeof(State), alignof(State));
        } else {
            return_foreign(block, sizeof(State), alignof(State));
        }
    }

    void detach() noexcept;

    std::size_t allocations() const noexcept { return allocations_; }
    std::size_t reclaimed() const noexcept { return reclaimed_; }
    std::size_t upstream_allocations() const noexcept { return pool_.upstream_allocations(); }
};

} // namespace okonomiyaki::runtime::detail
