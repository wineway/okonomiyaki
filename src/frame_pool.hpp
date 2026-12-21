#pragma once

#include <okonomiyaki/runtime/task.hpp>

#include <cstring>
#include <limits>
#include <new>

namespace okonomiyaki::runtime::detail {

inline void* new_block(shard_storage* owner, std::size_t size) {
    // After frame destruction its payload doubles as a foreign return node.
    static_assert(sizeof(task<>::promise_type) >= sizeof(returned_block));
    const auto tag = reinterpret_cast<std::uintptr_t>(owner);
    if (size > std::numeric_limits<std::size_t>::max() - sizeof(tag)) [[unlikely]] {
        throw std::bad_alloc();
    }
    const auto bytes = size + sizeof(tag);
    const auto alignment = frame_alignment(size);
    auto* block = owner ? owner->allocate_frame(bytes, alignment)
                        : std::pmr::new_delete_resource()->allocate(bytes, alignment);
    std::memcpy(static_cast<std::byte*>(block) + size, &tag, sizeof(tag));
    return block;
}

inline void delete_block(shard_storage* owner, void* block, std::size_t size) noexcept {
    const auto bytes = size + sizeof(std::uintptr_t);
    const auto alignment = frame_alignment(size);
    if (owner) {
        owner->deallocate_frame(block, bytes, alignment);
    } else {
        std::pmr::new_delete_resource()->deallocate(block, bytes, alignment);
    }
}

} // namespace okonomiyaki::runtime::detail
