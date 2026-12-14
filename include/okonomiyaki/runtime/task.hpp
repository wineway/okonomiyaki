#pragma once

#include <okonomiyaki/runtime/future.hpp>

#include <coroutine>
#include <cstddef>
#include <exception>
#include <optional>
#include <stdexcept>
#include <type_traits>
#include <utility>
#include <variant>

namespace okonomiyaki::runtime {
namespace detail {

template <class T>
class queued_task;
template <class Inputs>
class when_all_awaiter;

// A scheduled root transfers its result directly to the owning job.
// Nested tasks use symmetric transfer to their parent instead.
struct root_completion {
    std::coroutine_handle<> (*complete)(root_completion*, std::coroutine_handle<>) noexcept;
};

struct queued_entry : ready_node, root_completion {
    void (*launch)(queued_entry*) noexcept;
};

[[noreturn]] void throw_consumed_task();
void capture_exception(std::exception_ptr& error) noexcept;
void* allocate_frame(std::size_t bytes);
void free_frame(void* frame, std::size_t bytes) noexcept;

#ifdef OKONOMIYAKI_ENABLE_COROUTINE_CALLERS
// The initial resumption and every subsequent await_resume run inside the
// coroutine's resume function. Its physical frame can change after a yield.
struct initial_awaiter : std::suspend_always {
    [[gnu::always_inline]] void await_resume() const noexcept { dispatcher.mark_resumed(); }
};
#endif

struct yield_awaiter {
    // Either a ready peer or a remaining turn implies an active worker.
    // Validate the empty, zero-budget case before suspending so that a task
    // manually resumed outside the scheduler reports a logic error.
    bool await_ready() const {
        if (!dispatcher.ready.tail && !dispatcher.remaining) {
            (void)here();
        }
        return false;
    }

    template <class Promise>
    bool await_suspend(std::coroutine_handle<Promise> current) const noexcept {
#ifdef OKONOMIYAKI_ENABLE_COROUTINE_STACK
        const bool queued = dispatcher.defer(current.promise().node);
        if (queued) {
            dispatcher.set_current(nullptr);
        }
        return queued;
#else
        return dispatcher.defer(current.promise().node);
#endif
    }

#ifdef OKONOMIYAKI_ENABLE_COROUTINE_CALLERS
    [[gnu::always_inline]] void await_resume() const noexcept { dispatcher.mark_resumed(); }
#else
    void await_resume() const noexcept {}
#endif
};

// A frame has exactly one completion destination. The FIFO case points to
// the suspended parent's embedded queue node, without an adapter callback.
using continuation =
    std::variant<std::monostate, std::coroutine_handle<>, ready_node*, root_completion*>;

struct final_awaiter {
    bool await_ready() const noexcept { return false; }

    template <class Promise>
    std::coroutine_handle<> await_suspend(std::coroutine_handle<Promise> frame) const noexcept {
        auto& destination = frame.promise().destination;
        if (auto* parent = std::get_if<std::coroutine_handle<>>(&destination)) [[likely]] {
#ifdef OKONOMIYAKI_ENABLE_COROUTINE_STACK
            // A direct task can also be resumed manually outside a worker.
            if (dispatcher.stack) [[likely]] {
                dispatcher.set_current(frame.promise().node.parent);
            }
#endif
            return *parent;
        }
        if (auto* waiter = std::get_if<ready_node*>(&destination)) {
            return dispatcher.schedule(**waiter);
        }
        if (auto* job = std::get_if<root_completion*>(&destination)) {
            auto* entry = *job;
#ifdef OKONOMIYAKI_ENABLE_COROUTINE_STACK
            // Completion callbacks can destroy the frame or start a different waiter.
            dispatcher.set_current(nullptr);
#endif
            return entry->complete(entry, frame);
        }
        frame.destroy();
        return std::noop_coroutine();
    }
    void await_resume() const noexcept {}
};

template <class T>
struct task_result {
    std::optional<T> value;

    template <class U>
    void return_value(U&& result) noexcept(std::is_nothrow_constructible_v<T, U&&>) {
        value.emplace(std::forward<U>(result));
    }

    T take() { return std::move(*value); }
};

template <>
struct task_result<void> {
    void return_void() noexcept {}
    void take() noexcept {}
};

} // namespace detail

namespace this_shard {
[[nodiscard]] inline detail::yield_awaiter yield() noexcept {
    return {};
}
} // namespace this_shard

// Lazy, move-only, single-consumer coroutine.
template <class T = void>
class [[nodiscard]] task {
public:
    using value_type = T;
    struct promise_type;
    using handle_type = std::coroutine_handle<promise_type>;

#ifdef OKONOMIYAKI_ENABLE_COROUTINE_CALLERS
    struct promise_type : detail::task_result<T>, detail::task_node {
#else
    struct promise_type : detail::task_result<T> {
        detail::ready_node node;
#endif
        detail::continuation destination;
        std::exception_ptr error;

        bool started() const noexcept {
            return !std::holds_alternative<std::monostate>(destination);
        }

        static void* operator new(std::size_t size) {
            auto* cache = detail::dispatcher.frames;
            if (detail::frame_slots::accepts(size) && cache) [[likely]] {
                if (auto* ptr = cache->slots.slot(size).take()) [[likely]] {
                    ++cache->slots.hits;
                    return ptr;
                }
            }
            return detail::allocate_frame(size);
        }
        static void operator delete(void* ptr, std::size_t size) noexcept {
            auto* cache = detail::dispatcher.frames;
            if (detail::frame_slots::accepts(size) && cache) [[likely]] {
                if (detail::frame_owner(ptr, size) == cache &&
                    cache->slots.slot(size).put(ptr, cache->slots.extra_limit)) [[likely]] {
                    return;
                }
            }
            detail::free_frame(ptr, size);
        }

#ifdef OKONOMIYAKI_ENABLE_COROUTINE_CALLERS
        [[gnu::always_inline]]
#endif
        task get_return_object() noexcept {
            auto handle = handle_type::from_promise(*this);
            node.handle = handle;
#ifdef OKONOMIYAKI_ENABLE_COROUTINE_CALLERS
            record_callers(__builtin_frame_address(0));
#endif
            return task{handle};
        }

#ifdef OKONOMIYAKI_ENABLE_COROUTINE_CALLERS
        detail::initial_awaiter initial_suspend() const noexcept { return {}; }
#else
        std::suspend_always initial_suspend() const noexcept { return {}; }
#endif
        detail::final_awaiter final_suspend() const noexcept { return {}; }
        void unhandled_exception() noexcept { detail::capture_exception(error); }

        // Only allow suspension points that preserve shard ownership during shutdown.
        detail::yield_awaiter await_transform(detail::yield_awaiter yield) const noexcept {
            return yield;
        }

        template <class U>
        task<U> await_transform(task<U>&& child) const noexcept {
            return std::move(child);
        }

        template <class U>
        detail::queued_task<U> await_transform(detail::queued_task<U>&& child) const noexcept {
            return std::move(child);
        }

        template <class U>
        future<U> await_transform(future<U>&& result) const noexcept {
            return std::move(result);
        }

        template <class Inputs>
        detail::when_all_awaiter<Inputs>
        await_transform(detail::when_all_awaiter<Inputs>&& group) const noexcept {
            return std::move(group);
        }
    };

    task(task&& other) noexcept : handle_(std::exchange(other.handle_, {})) {}
    task& operator=(task&& other) noexcept {
        task tmp{std::move(other)};
        std::swap(handle_, tmp.handle_);
        return *this;
    }
    ~task() {
        if (handle_) {
            handle_.destroy();
        }
    }

    // Wait in FIFO order on this shard, with the caller keeping the frame alive.
    [[nodiscard]] detail::queued_task<T> queued() && noexcept;

    bool await_ready() const noexcept { return false; }
    handle_type await_suspend(std::coroutine_handle<> parent) const {
        if (!handle_ || handle_.promise().started()) {
            detail::throw_consumed_task();
        }
        handle_.promise().destination = parent;
#ifdef OKONOMIYAKI_ENABLE_COROUTINE_STACK
        if (auto* stack = detail::dispatcher.stack) [[likely]] {
            auto& node = handle_.promise().node;
            node.parent = stack->current;
            detail::dispatcher.set_current(&node);
        }
#endif
        return handle_;
    }
#ifdef OKONOMIYAKI_ENABLE_COROUTINE_CALLERS
    [[gnu::always_inline]]
#endif
    T await_resume() const {
#ifdef OKONOMIYAKI_ENABLE_COROUTINE_CALLERS
        detail::dispatcher.mark_resumed();
#endif
        auto& promise = handle_.promise();
        if (promise.error) {
            std::rethrow_exception(promise.error);
        }
        return promise.take();
    }

private:
    friend class scheduler;
    friend class detail::queued_task<T>;
    template <class>
    friend class detail::when_all_awaiter;
    explicit task(handle_type handle) noexcept : handle_(handle) {}

    handle_type handle_;
};

namespace detail {

// Stored in the suspended parent, so neither a future nor a queue allocation
// is needed. The child stays at final_suspend until the parent reads it.
template <class T>
class [[nodiscard]] queued_task final {
    task<T> child_;

public:
    explicit queued_task(task<T>&& child) noexcept : child_(std::move(child)) {}

    bool await_ready() const noexcept { return false; }

    template <class P>
    std::coroutine_handle<> await_suspend(std::coroutine_handle<P> parent) {
        (void)here();
        if (!child_.handle_ || child_.handle_.promise().started()) {
            detail::throw_consumed_task();
        }
        auto& child = child_.handle_.promise();
        child.destination = &parent.promise().node;
#ifdef OKONOMIYAKI_ENABLE_COROUTINE_STACK
        child.node.parent = &parent.promise().node;
#endif
        return dispatcher.schedule(child.node);
    }

#ifdef OKONOMIYAKI_ENABLE_COROUTINE_CALLERS
    [[gnu::always_inline]]
#endif
    T await_resume() const {
        return child_.await_resume();
    }
};
} // namespace detail

template <class T>
detail::queued_task<T> task<T>::queued() && noexcept {
    return detail::queued_task<T>{std::move(*this)};
}

} // namespace okonomiyaki::runtime
