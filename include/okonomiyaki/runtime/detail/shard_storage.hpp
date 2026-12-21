#pragma once

#include <okonomiyaki/memory/shard_resource.hpp>
#include <okonomiyaki/runtime/detail/worker.hpp>

#include <array>
#include <atomic>
#include <new>
#include <utility>

namespace okonomiyaki::runtime::detail {

enum class block_kind : unsigned char { state, frame };

struct returned_block {
    returned_block* next;
    std::size_t bytes;
    std::size_t alignment;
    block_kind kind;
};

class frame_stack;

// A single hot frame per exact size needs no link in its payload. Keep
// additional frames in the same bin so a burst also hits without a call
// back into the scheduler.
struct frame_slots {
    struct entry {
        entry* next;
    };
    struct bin {
        void* first = nullptr;
        entry* rest = nullptr;
        std::size_t count = 0; // Excludes the direct slot.

        void* take() noexcept {
            if (first) [[likely]] {
                return std::exchange(first, nullptr);
            }
            auto* frame = rest;
            if (frame) {
                rest = frame->next;
                --count;
            }
            return frame;
        }

        bool put(void* frame, std::size_t extra_limit) noexcept {
            if (!first) [[likely]] {
                first = frame;
                return true;
            }
            if (count == extra_limit) {
                return false;
            }
            rest = ::new (frame) entry{rest};
            ++count;
            return true;
        }
    };

    static constexpr std::size_t max_size = 1024;
    std::array<bin, max_size / sizeof(void*)> bins{};
    std::size_t hits = 0;
    std::size_t misses = 0;
    std::size_t stack_allocations = 0;
    std::size_t stack_frames = 0;
    frame_stack* spare = nullptr;
    const std::size_t limit;
    const std::size_t stack_bytes;

    frame_slots(std::size_t capacity, std::size_t bytes) noexcept
        : limit(capacity), stack_bytes(bytes) {}
    static constexpr bool accepts(std::size_t size) noexcept {
        return size > 0 && size <= max_size && size % sizeof(void*) == 0;
    }
    bin& slot(std::size_t size) noexcept { return bins[size / sizeof(void*) - 1]; }

    void* take(std::size_t size) noexcept {
        auto* ptr = slot(size).take();
        if (ptr) [[likely]] {
            ++hits;
        }
        return ptr;
    }
    bool put(void* ptr, std::size_t size) noexcept { return slot(size).put(ptr, limit - 1); }
};

// States and lazy frames may outlive the worker. Count outstanding blocks on
// their owner only. Foreign frees reuse the payload itself as a return message.
class shard_storage final {
    friend class frame_stack;

public:
    frame_slots slots;

private:
    // Peers read the routing id on a foreign free. Keep it off the lines
    // written by the local frame hit counter and the arena's page lists.
    alignas(64) const std::size_t home_;
    alignas(64) memory::shard_resource arena_;
    memory::shard_resource::pool pool_{arena_};
    memory::shard_resource::pool jobs_{arena_};
    const bool pool_states_;
    const bool pool_jobs_;
    std::size_t allocations_ = 0;
    std::size_t live_ = 0;
    bool deferred_ = false;
    bool prefer_external_ = true;
    intrusive_queue<returned_block> peers_;
    returned_block* external_ = nullptr;
    const std::size_t budget_;
    std::size_t reclaimed_ = 0;
    std::size_t frames_reclaimed_ = 0;

    // The sentinel offers exclusive ownership to the next late return.
    // Any other value means there is an owner accepting concurrent pushes.
    static inline constinit returned_block unowned_{};
    static_assert(std::atomic<returned_block*>::is_always_lock_free);
    alignas(64) std::atomic<returned_block*> returned_{nullptr};

    void recycle_state(void* block, std::size_t bytes, std::size_t alignment) noexcept {
        if (pool_states_) [[likely]] {
            pool_.deallocate(block, bytes, alignment);
        } else {
            arena_.deallocate(block, bytes, alignment);
        }
        --live_;
    }

    void recycle_frame(void* block, std::size_t bytes, std::size_t alignment) noexcept {
        arena_.deallocate(block, bytes, alignment);
        --live_;
    }

    void recycle(returned_block* item) noexcept;
    bool return_to_owner(returned_block& item) noexcept;
    void retire() noexcept;
    void return_foreign(void* block, std::size_t bytes, std::size_t alignment,
                        block_kind kind) noexcept;

public:
    shard_storage(std::size_t home, std::size_t capacity, std::size_t budget, bool pool_states,
                  bool pool_jobs, std::size_t frames_per_size, std::size_t frame_stack_bytes)
        : slots(frames_per_size, frame_stack_bytes), home_(home),
          arena_(capacity, [this] noexcept { clear_frames(); }), pool_states_(pool_states),
          pool_jobs_(pool_jobs), budget_(budget) {}

    memory::shard_resource& arena() noexcept { return arena_; }
    std::pmr::memory_resource* jobs() noexcept {
        if (pool_jobs_) {
            return &jobs_;
        }
        return &arena_;
    }

    void accept(intrusive_queue<returned_block> batch) noexcept {
        peers_.append(batch);
        deferred_ = true;
    }
    bool has_backlog() const noexcept { return deferred_; }
    void reclaim() noexcept;
    // Only the event loop looks for new external returns. Allocation touches
    // private lists exclusively, even when there is a backlog to recycle.
    void poll_returns() noexcept {
        if (!external_ && returned_.load(std::memory_order_relaxed)) [[unlikely]] {
            external_ = returned_.exchange(nullptr, std::memory_order_acquire);
            deferred_ = true;
        }
        if (has_backlog()) [[unlikely]] {
            reclaim();
        }
    }

    template <class State>
    void* allocate() {
        static_assert(sizeof(State) >= sizeof(returned_block));
        static_assert(alignof(State) >= alignof(returned_block));
        if (has_backlog()) [[unlikely]] {
            reclaim();
        }
        void* block;
        if (pool_states_) [[likely]] {
            block = pool_.allocate(sizeof(State), alignof(State));
            ++allocations_;
        } else {
            block = arena_.allocate(sizeof(State), alignof(State));
        }
        ++live_;
        return block;
    }

    template <class State>
    void deallocate(State* block) noexcept {
        if (current_storage() == this) [[likely]] {
            recycle_state(block, sizeof(State), alignof(State));
        } else {
            return_foreign(block, sizeof(State), alignof(State), block_kind::state);
        }
    }

    void* allocate_frame(std::size_t bytes, std::size_t alignment) {
        auto* block = arena_.allocate(bytes, alignment);
        ++live_;
        return block;
    }
    void deallocate_frame(void* block, std::size_t bytes, std::size_t alignment) noexcept {
        if (current_storage() == this) {
            recycle_frame(block, bytes, alignment);
        } else {
            return_foreign(block, bytes, alignment, block_kind::frame);
        }
    }

    void clear_frames() noexcept;
    void detach() noexcept;
    std::size_t allocations() const noexcept { return allocations_; }
    std::size_t reclaimed() const noexcept { return reclaimed_; }
    std::size_t frames_reclaimed() const noexcept { return frames_reclaimed_; }
    std::size_t upstream_allocations() const noexcept { return pool_.refills(); }
    std::size_t job_allocations(std::size_t requests) const noexcept {
        return pool_jobs_ ? jobs_.refills() : requests;
    }
};

} // namespace okonomiyaki::runtime::detail
