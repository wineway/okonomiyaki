#include <okonomiyaki/runtime/detail/shard_storage.hpp>

#include "frame_pool.hpp"

#include <utility>

namespace okonomiyaki::runtime::detail {

namespace {
frame_stack* create_stack(shard_storage* home) {
    const auto bytes = home->slots.stack_bytes;
    auto* base = static_cast<std::byte*>(home->allocate_frame(bytes, alignof(frame_stack)));
    // Page-aligned roots at identical offsets compete for the same L1
    // sets. Stagger large stacks by cache lines, using < 1/8 of the block.
    constexpr auto page = memory::shard_resource::page_size;
    std::size_t offset = 0;
    if (bytes >= 2 * page) {
        const auto lines = bytes < 4 * page ? 16U : 32U;
        offset = (home->slots.stack_allocations % lines) * 64;
    }
    ++home->slots.stack_allocations;
    return ::new (base + offset) frame_stack{home, base + bytes};
}
} // namespace

void* frame_chain::start_stack(std::size_t size, std::size_t alignment) {
    auto* home = current_storage();
    const auto bytes = home->slots.stack_bytes;
    // An oversized frame can use the pool without reserving a stack.
    if (size > bytes - frame_stack::overhead()) {
        return nullptr;
    }

    auto* stack = std::exchange(home->slots.spare, nullptr);
    if (!stack) {
        stack = create_stack(home);
    }
    auto* ptr = stack->push(size, alignment);
    if (!ptr) [[unlikely]] {
        // Before the first successful push we can reclaim the optional
        // cache-line padding without moving any live frames.
        auto* end = stack->end_;
        auto* base = end - bytes;
        if (base != reinterpret_cast<std::byte*>(stack)) {
            stack = ::new (base) frame_stack{home, end};
            ptr = stack->push(size, alignment);
        }
        if (!ptr) {
            // Let the fallback allocation reclaim the unused block.
            stack->close();
            return nullptr;
        }
    }
    stack_ = stack;
    return ptr;
}

void frame_stack::dispose() noexcept {
    const auto bytes = home_->slots.stack_bytes;
    home_->recycle_frame(end_ - bytes, bytes, alignof(frame_stack));
}

// Cached frames still count as live. Drop them before detaching and
// whenever the arena needs to repurpose their pages.
void shard_storage::clear_frames() noexcept {
    if (auto* stack = std::exchange(slots.spare, nullptr)) {
        stack->dispose();
    }
    for (std::size_t i = 0; i < slots.bins.size(); ++i) {
        while (auto* block = slots.bins[i].take()) {
            delete_block(this, block, (i + 1) * sizeof(void*));
        }
    }
}

void shard_storage::recycle(returned_block* item) noexcept {
    if (item->kind == block_kind::state) {
        recycle_state(item, item->bytes, item->alignment);
        ++reclaimed_;
        return;
    }
    recycle_frame(item, item->bytes, item->alignment);
    ++frames_reclaimed_;
}

void shard_storage::reclaim() noexcept {
    // Both sources share one budget. Alternate priority even with a budget of one.
    const bool first = prefer_external_;
    if (external_ && !peers_.empty()) {
        prefer_external_ = !first;
    }
    std::size_t count = 0;
    while (count < budget_ && (external_ || !peers_.empty())) {
        auto* item = external_ && (first || peers_.empty())
                         ? std::exchange(external_, external_->next)
                         : peers_.pop();
        recycle(item);
        ++count;
    }
    deferred_ = external_ || !peers_.empty();
}

void shard_storage::return_foreign(void* block, std::size_t bytes, std::size_t alignment,
                                   block_kind kind) noexcept {
    auto* item = ::new (block) returned_block{nullptr, bytes, alignment, kind};
    if (dispatcher.worker && return_to_owner(*item)) {
        return;
    }
    auto* head = returned_.load(std::memory_order_relaxed);
    for (;;) {
        if (head == &unowned_) {
            // The shard has left. Exactly one late return takes over the
            // allocator. Racing returns can still enqueue without waiting.
            if (returned_.compare_exchange_weak(head, nullptr, std::memory_order_acquire,
                                                std::memory_order_relaxed)) {
                recycle(item);
                retire();
                return;
            }
        } else {
            // Never dereference head here. It may already have been reclaimed.
            item->next = head;
            if (returned_.compare_exchange_weak(head, item, std::memory_order_release,
                                                std::memory_order_relaxed)) {
                return; // The owner can now recycle the block and delete this pool.
            }
        }
    }
}

void shard_storage::detach() noexcept {
    // All SPSC deliveries have finished. Drain private leftovers first.
    while (has_backlog()) {
        reclaim();
    }
    retire();
}

void shard_storage::retire() noexcept {
    // Every queued or in-flight return pins its own block.
    // Pass ownership only from an empty stack, otherwise drain the racing batch.
    while (live_) {
        returned_block* empty = nullptr;
        if (returned_.compare_exchange_strong(empty, &unowned_, std::memory_order_release,
                                              std::memory_order_relaxed)) {
            return; // No further access after publishing the handoff.
        }
        auto* batch = returned_.exchange(nullptr, std::memory_order_acquire);
        while (batch) {
            auto* item = std::exchange(batch, batch->next);
            recycle(item);
        }
    }
    delete this;
}

} // namespace okonomiyaki::runtime::detail
