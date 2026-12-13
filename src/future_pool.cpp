#include <okonomiyaki/runtime/detail/future_pool.hpp>

#include <utility>

namespace okonomiyaki::runtime::detail {

void future_pool::reclaim() noexcept {
    // Detach a whole stack in O(1). Keep it private until its last block is
    // recycled, so newer arrivals cannot bury an older block indefinitely.
    if (!external_ && returned_.load(std::memory_order_relaxed)) {
        external_ = returned_.exchange(nullptr, std::memory_order_acquire);
    }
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
        recycle(item, item->bytes, item->alignment);
        ++count;
    }
    deferred_ = external_ || !peers_.empty();
    reclaimed_ += count;
}

void future_pool::return_foreign(void* block, std::size_t bytes, std::size_t alignment) noexcept {
    auto* item = ::new (block) returned_block{nullptr, bytes, alignment};
    if (current_worker && return_to_owner(*item)) {
        return;
    }
    auto* head = returned_.load(std::memory_order_relaxed);
    for (;;) {
        if (head == &unowned_) {
            // The shard has left. Exactly one late return takes over the
            // allocator. Racing returns can still enqueue without waiting.
            if (returned_.compare_exchange_weak(head, nullptr, std::memory_order_acquire,
                                                std::memory_order_relaxed)) {
                recycle(block, bytes, alignment);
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

void future_pool::detach() noexcept {
    // All SPSC deliveries have finished. Drain private leftovers first.
    while (has_backlog()) {
        reclaim();
    }
    retire();
}

void future_pool::retire() noexcept {
    // live_ includes every queued block and every producer still publishing.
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
            recycle(item, item->bytes, item->alignment);
        }
    }
    delete this;
}

} // namespace okonomiyaki::runtime::detail
