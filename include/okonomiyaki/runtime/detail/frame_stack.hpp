#pragma once

#include <okonomiyaki/runtime/detail/shard_storage.hpp>

#include <algorithm>
#include <cassert>
#include <cstdint>
#include <cstring>
#include <exception>
#include <limits>
#include <memory>
#include <new>
#include <utility>

namespace okonomiyaki::runtime::detail {

// The size-only coroutine hook also serves frames with over-aligned
// temporaries. Their alignment divides the padded size. Apply the same
// conservative alignment to the exact-size pool and to each stack push.
inline std::size_t frame_alignment(std::size_t size) noexcept {
    return std::max(alignof(returned_block), size & (std::size_t{0} - size));
}

// Pool frames store their owner. Every stack frame stores its previous
// top with the low bit set, including the frame at the bottom.
static_assert(alignof(shard_storage) >= 2);
inline std::uintptr_t frame_tag(void* ptr, std::size_t size) noexcept {
    std::uintptr_t tag;
    std::memcpy(&tag, static_cast<std::byte*>(ptr) + size, sizeof(tag));
    return tag;
}

// Rewinding past a live frame would overwrite it on the next push. Keep the
// check in release builds, including on exception and cancellation paths.
inline void require_frame_order(bool valid) noexcept {
    assert(valid &&
           "coroutine stack frames must stay on their chain and be destroyed in LIFO order");
    if (!valid) [[unlikely]] {
        std::terminate();
    }
}

// The stack grows by [alignment padding, frame, tag].
class frame_stack {
    friend class frame_chain;
    friend class shard_storage;

    shard_storage* const home_;
    std::byte* const end_;
    std::byte* top_ = begin();

    std::byte* begin() noexcept { return reinterpret_cast<std::byte*>(this + 1); }
    void dispose() noexcept;

public:
    frame_stack(shard_storage* home, std::byte* end) noexcept : home_(home), end_(end) {}

    static constexpr std::size_t overhead() noexcept {
        return sizeof(frame_stack) + sizeof(std::uintptr_t);
    }

    static constexpr std::size_t minimum_size() noexcept {
        return overhead() + sizeof(returned_block);
    }

    static constexpr bool accepts(std::size_t size) noexcept {
        return size >= sizeof(returned_block) && size % alignof(std::uintptr_t) == 0;
    }

private:
    void* push(std::size_t size, std::size_t alignment) noexcept {
        if (size > std::numeric_limits<std::size_t>::max() - sizeof(std::uintptr_t)) [[unlikely]] {
            return nullptr;
        }
        auto space = static_cast<std::size_t>(end_ - top_);
        void* ptr = top_;
        if (!std::align(alignment, size + sizeof(std::uintptr_t), ptr, space)) [[unlikely]] {
            return nullptr;
        }
        // Pop must reclaim the alignment padding as well as the frame.
        const auto tag = reinterpret_cast<std::uintptr_t>(top_) | 1;
        auto* trailer = static_cast<std::byte*>(ptr) + size;
        std::memcpy(trailer, &tag, sizeof(tag));
        top_ = trailer + sizeof(tag);
        ++home_->slots.stack_frames;
        return ptr;
    }

    void close() noexcept {
        require_frame_order(top_ == begin());
        if (home_->slots.limit && !home_->slots.spare) {
            home_->slots.spare = this;
        } else {
            dispose();
        }
    }
};

// Reserve the block on the first allocation that fits. An oversized root
// can still start a stack later when it calls a smaller child. Once
// acquired, the block stays with this chain until finish(), even if empty.
class frame_chain {
    frame_stack* stack_ = nullptr;

    void* start_stack(std::size_t size, std::size_t alignment);

public:
    void* allocate(std::size_t size) {
        if (!frame_stack::accepts(size)) [[unlikely]] {
            return nullptr;
        }
        const auto alignment = frame_alignment(size);
        return stack_ ? stack_->push(size, alignment) : start_stack(size, alignment);
    }

    static void pop(void* ptr, std::size_t size, std::uintptr_t tag) noexcept {
        auto* chain = dispatcher.chain;
        auto* end = static_cast<std::byte*>(ptr) + size + sizeof(tag);
        require_frame_order(chain && chain->stack_ && chain->stack_->top_ == end);
        chain->stack_->top_ = reinterpret_cast<std::byte*>(tag - 1);
    }

    // The completing job can now reuse the chain's storage for its result.
    static void finish() noexcept {
        auto* chain = std::exchange(dispatcher.chain, nullptr);
        if (chain && chain->stack_) {
            chain->stack_->close();
        }
    }
};

} // namespace okonomiyaki::runtime::detail
