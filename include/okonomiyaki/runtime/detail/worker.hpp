#pragma once

#ifdef OKONOMIYAKI_ENABLE_COROUTINE_STACK
#include <okonomiyaki/runtime/detail/coroutine_stack.h>
#endif

#include <atomic>
#include <coroutine>
#include <cstddef>
#include <stdexcept>
#include <type_traits>
#include <variant>

namespace okonomiyaki::runtime {

class scheduler;
namespace detail {

// One queue link per frame. A suspended coroutine can only be ready once.
struct ready_node {
    std::coroutine_handle<> handle{};
#ifdef OKONOMIYAKI_ENABLE_COROUTINE_STACK
    // All tasks start as roots, including frames reused from the cache.
    ready_node* parent = nullptr;
#endif
    // Only the external inbox has concurrent link writers. Reuse the same
    // word so local scheduling keeps plain pointer operations and frame size.
    union {
        std::monostate inactive;
        ready_node* next;
        std::atomic<ready_node*> inbound;
    };

    // A local tail needs no link. Each transport initializes its own
    // member before handing a node to another thread.
    constexpr ready_node() noexcept : inactive{} {}
};

class frame_chain;

// Keep the sampled prefix and the non-coroutine inbox nodes unchanged.
struct task_node {
    ready_node node;
#ifdef OKONOMIYAKI_ENABLE_COROUTINE_CALLERS
    coroutine_callers callers{};

    void record_callers(void* factory_frame) noexcept;
#endif
    // A lazy task records the chain it was created in, even on overflow.
    // Once started, the same slot selects the allocator on every resumption.
    frame_chain* chain;
    task_node() noexcept {}
};
static_assert(std::is_standard_layout_v<task_node>);
static_assert(offsetof(task_node, node) == 0);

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

class shard_storage;

// Peer workers only need the routing identity. Everything used to move
// between ready coroutines stays private to the worker executing them.
struct alignas(64) worker_context {
    scheduler* owner;
    std::size_t id;
    shard_storage* storage = nullptr;
};

struct dispatch_state {
    worker_context* worker = nullptr;
    // The cache serves roots without a stack and frames that overflow it.
    shard_storage* frame_cache = nullptr;
    ready_queue ready{};
    std::size_t remaining = 0;
    std::size_t suspended = 0;
    frame_chain* chain = nullptr;
    bool default_frame_stack = false;

#ifdef OKONOMIYAKI_ENABLE_COROUTINE_STACK
    coroutine_stack_page* stack = nullptr;

    void open_stack();
    void close_stack() noexcept;

#ifdef OKONOMIYAKI_ENABLE_COROUTINE_CALLERS
    void* actor_frame = nullptr;
    unsigned long next_identity = 0;

    // An await_resume can also be used to collect a child's result inside
    // when_all. Only the first resumption since set_current sets the boundary.
    [[gnu::always_inline]] void mark_resumed() noexcept {
        if (!actor_frame && stack && stack->current) {
            actor_frame = __builtin_frame_address(0);
        }
    }
#endif

    // The reader interrupts this very thread. Publish initialized links before
    // the aligned store, and retire the old top before its frame can be freed.
    void set_current(ready_node* node) noexcept {
#ifdef OKONOMIYAKI_ENABLE_COROUTINE_CALLERS
        actor_frame = nullptr;
#endif
        auto* page = stack;
        std::atomic_signal_fence(std::memory_order_release);
        page->current = node;
        std::atomic_signal_fence(std::memory_order_acquire);
    }
#endif

    // Only nodes with a coroutine handle have a task_node enclosing them.
    void activate(ready_node& node) noexcept {
        chain = reinterpret_cast<task_node*>(&node)->chain;
#ifdef OKONOMIYAKI_ENABLE_COROUTINE_STACK
        set_current(&node);
#endif
    }

    // The local FIFO stops at tail, so a new tail needs no null link.
    // Transport batches still use push() to terminate the list.
    void enqueue(ready_node& node) noexcept { ready.append({&node, &node}); }

    // Queue the node unless it would be picked immediately. Returning
    // false consumes one turn for the caller to resume it directly.
    bool defer(ready_node& node) noexcept {
        if (ready.tail) [[likely]] {
            ready.tail->next = &node;
        } else if (remaining) {
            --remaining;
            return false;
        } else {
            ready.head = &node;
        }
        // A local tail's next link is overwritten before it is ever read.
        ready.tail = &node;
        return true;
    }

    // Queued children and returning parents follow the same FIFO and quota.
    std::coroutine_handle<> schedule(ready_node& node) noexcept {
        if (defer(node)) {
#ifdef OKONOMIYAKI_ENABLE_COROUTINE_STACK
            set_current(nullptr);
#endif
            return std::noop_coroutine();
        }
        activate(node);
        return node.handle;
    }
};

// The executable can address inline TLS directly. Keep a single instance
// across ELF shared libraries, including clients built with hidden visibility.
#if defined(__ELF__)
[[gnu::visibility("default")]] inline thread_local constinit dispatch_state dispatcher{};
#else
extern thread_local constinit dispatch_state dispatcher;
#endif

// Keep exception construction out of the generated coroutine resume functions.
[[noreturn]] void throw_no_worker();

inline worker_context& here() {
    if (!dispatcher.worker) [[unlikely]] {
        throw_no_worker();
    }
    return *dispatcher.worker;
}

inline bool on_worker() noexcept {
    return dispatcher.worker != nullptr;
}

inline shard_storage* current_storage() noexcept {
    return dispatcher.worker ? dispatcher.worker->storage : nullptr;
}

} // namespace detail
} // namespace okonomiyaki::runtime
