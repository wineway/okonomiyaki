#pragma once

#include <okonomiyaki/runtime/task.hpp>

#include <algorithm>
#include <cstring>
#include <limits>
#include <new>

namespace okonomiyaki::runtime::detail {

// The size-only coroutine allocation hook also serves frames with over-aligned
// temporaries, e.g. task<void> forwarding a result to a promise. Frame alignment
// divides the padded frame size. Use its largest power-of-two divisor so all
// frames in an exact-size bin can safely reuse each other's blocks.
inline std::size_t frame_alignment(std::size_t size) noexcept {
    return std::max(alignof(returned_block), size & (std::size_t{0} - size));
}

inline void* new_block(shard_storage* owner, std::size_t size) {
    // After frame destruction its payload doubles as a foreign return node.
    static_assert(sizeof(task<>::promise_type) >= sizeof(returned_block));
    if (size > std::numeric_limits<std::size_t>::max() - sizeof(owner)) [[unlikely]] {
        throw std::bad_alloc();
    }
    const auto bytes = size + sizeof(owner);
    const auto alignment = frame_alignment(size);
    auto* block = owner ? owner->allocate_frame(bytes, alignment)
                        : std::pmr::new_delete_resource()->allocate(bytes, alignment);
    std::memcpy(static_cast<std::byte*>(block) + size, &owner, sizeof(owner));
    return block;
}

inline void delete_block(shard_storage* owner, void* block, std::size_t size) noexcept {
    const auto bytes = size + sizeof(owner);
    const auto alignment = frame_alignment(size);
    if (owner) {
        owner->deallocate_frame(block, bytes, alignment);
    } else {
        std::pmr::new_delete_resource()->deallocate(block, bytes, alignment);
    }
}

} // namespace okonomiyaki::runtime::detail
