#pragma once

#include <array>
#include <atomic>
#include <coroutine>
#include <cstddef>
#include <stdexcept>

namespace okonomiyaki::runtime {

class scheduler;
namespace detail {

// One queue link per frame. A suspended coroutine can only be ready once.
struct ready_node {
    std::coroutine_handle<> handle{};
    // Only the external inbox has concurrent link writers. Reuse the same
    // word so local scheduling keeps plain pointer operations and frame size.
    union {
        ready_node* next;
        std::atomic<ready_node*> inbound;
    };

    constexpr ready_node() noexcept : next(nullptr) {}
};

template <class Node>
struct intrusive_queue {
    Node* head = nullptr;
    Node* tail = nullptr;

    bool empty() const noexcept { return head == nullptr; }

    void append(intrusive_queue batch) noexcept {
        if (batch.empty()) {
            return;
        }
        if (tail) {
            tail->next = batch.head;
        } else {
            head = batch.head;
        }
        tail = batch.tail;
    }

    void push(Node& node) noexcept {
        node.next = nullptr;
        append({&node, &node});
    }

    // Local rotation only. Link before advancing so a single peer works.
    // The tail link is never read until the next append overwrites it.
    void rotate(Node& node) noexcept {
        tail->next = &node;
        tail = &node;
        head = head->next;
    }

    Node* pop() noexcept {
        auto* node = head;
        if (node == tail) {
            head = tail = nullptr;
        } else {
            head = node->next;
        }
        return node;
    }
};

using ready_queue = intrusive_queue<ready_node>;

// One directly addressable block per size. The compiler knows the frame size
// at most call sites, so a hit needs no division, list walk or allocator call.
struct frame_slots {
    static constexpr std::size_t max_size = 1024;
    std::array<void*, max_size / sizeof(void*)> blocks{};
    std::size_t hits = 0;

    static constexpr bool accepts(std::size_t size) noexcept {
        return size > 0 && size <= max_size && size % sizeof(void*) == 0;
    }
    void*& slot(std::size_t size) noexcept { return blocks[size / sizeof(void*) - 1]; }
};

class future_pool;

// Place the state used by yield, co_await and Future allocation in one
// cache line, separate from the transport and pool bookkeeping.
struct alignas(64) worker_context {
    scheduler* owner;
    std::size_t id;
    ready_queue ready{};
    std::size_t remaining = 0;
    std::size_t suspended = 0;
    future_pool* state_storage = nullptr;

    // Starting a queued child and returning to its waiter each count as a
    // turn. Transfer directly only if that frame would be selected next.
    std::coroutine_handle<> schedule(ready_node& node) noexcept {
        if (remaining && ready.empty()) {
            --remaining;
            return node.handle;
        }
        ready.push(node);
        return std::noop_coroutine();
    }
};

extern thread_local constinit worker_context* current_worker;
extern thread_local constinit frame_slots* current_frames;

// Keep exception construction out of the generated coroutine resume functions.
[[noreturn]] void throw_no_worker();

inline worker_context& here() {
    if (!current_worker) [[unlikely]] {
        throw_no_worker();
    }
    return *current_worker;
}

inline bool on_worker() noexcept {
    return current_worker != nullptr;
}

inline future_pool* future_resource() noexcept {
    return current_worker ? current_worker->state_storage : nullptr;
}

} // namespace detail
} // namespace okonomiyaki::runtime
