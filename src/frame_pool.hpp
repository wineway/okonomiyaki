#pragma once

#include <okonomiyaki/runtime/scheduler.hpp>

#include <array>
#include <new>

namespace okonomiyaki::runtime::detail {

// The size-only coroutine allocation hook also serves frames with over-aligned
// temporaries, e.g. task<void> forwarding a result to a promise. Frame alignment
// divides the padded frame size. Use its largest power-of-two divisor so all
// frames in an exact-size bin can safely reuse each other's blocks.
inline std::size_t frame_alignment(std::size_t size) noexcept {
    return size & (std::size_t{0} - size);
}

inline void* new_block(std::size_t size) {
    const auto alignment = frame_alignment(size);
    if (alignment > __STDCPP_DEFAULT_NEW_ALIGNMENT__) {
        return ::operator new(size, std::align_val_t{alignment});
    }
    return ::operator new(size);
}

inline void delete_block(void* block, std::size_t size) noexcept {
    const auto alignment = frame_alignment(size);
    if (alignment > __STDCPP_DEFAULT_NEW_ALIGNMENT__) {
        ::operator delete(block, std::align_val_t{alignment});
    } else {
        ::operator delete(block);
    }
}

// All blocks are individually allocated. A frame can migrate unstarted or outlive
// its creating shard. Recycle on the destroying worker, never via an owner pointer.
class frame_pool {
    struct entry {
        entry* next;
    };
    struct bin {
        entry* head = nullptr;
        std::size_t count = 0;
    };
    static_assert(sizeof(entry) == sizeof(void*));
    std::array<bin, frame_slots::max_size / sizeof(entry)> bins_{};
    frame_pool_stats slow_;
    std::size_t limit_;

    bin* find(std::size_t size) noexcept {
        if (!frame_slots::accepts(size)) {
            return nullptr;
        }
        return &bins_[size / sizeof(entry) - 1];
    }

public:
    frame_slots slots;
    // The direct slot counts towards the user-specified limit. With a
    // zero limit, the worker leaves current_frames null as well.
    explicit frame_pool(std::size_t limit) : limit_(limit ? limit - 1 : 0) {}

    frame_pool_stats stats() const noexcept {
        auto result = slow_;
        result.requests += slots.hits;
        result.hits += slots.hits;
        for (auto* frame : slots.blocks) {
            result.cached += frame != nullptr;
        }
        return result;
    }

    frame_pool(const frame_pool&) = delete;
    frame_pool& operator=(const frame_pool&) = delete;
    ~frame_pool() {
        for (std::size_t i = 0; i < bins_.size(); ++i) {
            if (slots.blocks[i]) {
                delete_block(slots.blocks[i], (i + 1) * sizeof(void*));
            }
            auto& slot = bins_[i];
            while (slot.head) {
                auto* block = slot.head;
                slot.head = block->next;
                delete_block(block, (i + 1) * sizeof(entry));
            }
        }
    }

    void* allocate(std::size_t size) {
        ++slow_.requests;
        auto* slot = find(size);
        if (slot && slot->head) {
            auto* frame = slot->head;
            slot->head = frame->next;
            --slot->count;
            --slow_.cached;
            ++slow_.hits;
            return frame;
        }
        return new_block(size);
    }

    void release(void* frame, std::size_t size) noexcept {
        auto* slot = find(size);
        if (slot && slot->count < limit_) {
            slot->head = ::new (frame) entry{slot->head};
            ++slot->count;
            ++slow_.cached;
        } else {
            delete_block(frame, size);
        }
    }
};

} // namespace okonomiyaki::runtime::detail
