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

// A scheduled root transfers its result directly to the owning job.
// Nested tasks use symmetric transfer to their parent instead.
struct root_completion {
    std::coroutine_handle<> (*complete)(root_completion*, std::coroutine_handle<>) noexcept;
};

struct queued_entry : ready_node, root_completion {
    void (*launch)(queued_entry*) noexcept;
};

void capture_exception(std::exception_ptr& error) noexcept;
void* allocate_frame(std::size_t bytes);
void free_frame(void* frame, std::size_t bytes) noexcept;

std::coroutine_handle<> next_turn(worker_context& local, ready_node& current) noexcept;

struct yield_awaiter {
    // Validate before suspension. No code can migrate the coroutine between
    // this check and await_suspend, so the transfer itself cannot throw.
    bool await_ready() const {
        (void)here();
        return false;
    }

    template <class Promise>
    std::coroutine_handle<> await_suspend(std::coroutine_handle<Promise> current) const noexcept {
        auto& local = *current_worker;
        if (local.ready.empty() && local.remaining) {
            --local.remaining;
            return current;
        }
        return next_turn(local, current.promise().node);
    }

    void await_resume() const noexcept {}
};

// A frame has exactly one completion destination. The FIFO case points to
// the suspended parent's embedded queue node, without an adapter callback.
using continuation =
    std::variant<std::monostate, std::coroutine_handle<>, ready_node*, root_completion*>;

std::coroutine_handle<> finish_scheduled(const continuation& destination,
                                         std::coroutine_handle<> frame) noexcept;

struct final_awaiter {
    bool await_ready() const noexcept { return false; }

    template <class Promise>
    std::coroutine_handle<> await_suspend(std::coroutine_handle<Promise> frame) const noexcept {
        auto& destination = frame.promise().destination;
        if (auto* parent = std::get_if<std::coroutine_handle<>>(&destination)) [[likely]] {
            return *parent;
        }
        return finish_scheduled(destination, frame);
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

    struct promise_type : detail::task_result<T> {
        detail::ready_node node;
        detail::continuation destination;
        std::exception_ptr error;

        bool started() const noexcept {
            return !std::holds_alternative<std::monostate>(destination);
        }

        static void* operator new(std::size_t size) {
            auto* cache = detail::current_frames;
            if (detail::frame_slots::accepts(size) && cache) {
                auto& slot = cache->slot(size);
                if (slot) {
                    ++cache->hits;
                    return std::exchange(slot, nullptr);
                }
            }
            return detail::allocate_frame(size);
        }
        static void operator delete(void* ptr, std::size_t size) noexcept {
            auto* cache = detail::current_frames;
            if (detail::frame_slots::accepts(size) && cache) {
                auto& slot = cache->slot(size);
                if (!slot) {
                    slot = ptr;
                    return;
                }
            }
            detail::free_frame(ptr, size);
        }

        task get_return_object() noexcept {
            auto handle = handle_type::from_promise(*this);
            node.handle = handle;
            return task{handle};
        }

        std::suspend_always initial_suspend() const noexcept { return {}; }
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
            throw std::logic_error("task was already consumed");
        }
        handle_.promise().destination = parent;
        return handle_;
    }
    T await_resume() const {
        auto& promise = handle_.promise();
        if (promise.error) {
            std::rethrow_exception(promise.error);
        }
        return promise.take();
    }

private:
    friend class scheduler;
    friend class detail::queued_task<T>;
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
        auto& worker = here();
        if (!child_.handle_ || child_.handle_.promise().started()) {
            throw std::logic_error("task was already consumed");
        }
        auto& child = child_.handle_.promise();
        child.destination = &parent.promise().node;
        return worker.schedule(child.node);
    }

    T await_resume() const { return child_.await_resume(); }
};
} // namespace detail

template <class T>
detail::queued_task<T> task<T>::queued() && noexcept {
    return detail::queued_task<T>{std::move(*this)};
}

} // namespace okonomiyaki::runtime
