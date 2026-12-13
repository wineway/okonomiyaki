#pragma once

#include <okonomiyaki/runtime/detail/future_pool.hpp>

#include <atomic>
#include <chrono>
#include <coroutine>
#include <exception>
#include <future>
#include <memory>
#include <optional>
#include <semaphore>
#include <stdexcept>
#include <type_traits>
#include <utility>

namespace okonomiyaki::runtime {

template <class T>
class promise;

namespace detail {
void resume_on(worker_context& home, ready_node& node) noexcept;

inline void relax_cpu() noexcept {
#if defined(__i386__) || defined(__x86_64__)
    __builtin_ia32_pause();
#elif defined(__aarch64__)
    asm volatile("yield");
#else
    std::atomic_signal_fence(std::memory_order_seq_cst);
#endif
}

enum class phase : unsigned char {
    pending, // Manual promise, or a waiter that timed out.
    queued,  // Job and Future, with no waiter registered.
    blocked,
    suspended,
    local_waiter,
    forwarded,
    ready,     // Published with separate producer and consumer references.
    delivered, // Job finished first. The Future owns the state.
    abandoned  // Future dropped first. The job owns the state.
};

// Only the producer writes the result. The consumer chooses one way to receive it
// before publishing its registration. The exchange covers completion racing registration.
template <class T>
struct result_state {
    using state_type = result_state;
    // A job and an unregistered Future can transfer sole ownership with the
    // same CAS that publishes the result or discards the consumer. Manual
    // promises and non-local waiters keep both references through notification.
    std::atomic<phase> status;
    std::atomic<unsigned char> owners;
    std::binary_semaphore signal{0};
    future_pool* storage;
    void (*dispose)(result_state*) noexcept;
    std::optional<std::conditional_t<std::is_void_v<T>, bool, T>> value;
    std::exception_ptr error;
    // On a local submission the producer pre-fills home. Only the consumer
    // may change it, before publishing a subscription for a different shard.
    worker_context* home = nullptr;
    ready_node* continuation = nullptr;
    std::unique_ptr<std::promise<T>> bridge;

    explicit result_state(phase initial = phase::pending) noexcept
        : status(initial), owners(initial == phase::queued ? 2 : 1) {}

    void release() noexcept {
        auto mode = status.load(std::memory_order_acquire);
        if (mode == phase::queued &&
            status.compare_exchange_strong(mode, phase::abandoned, std::memory_order_acq_rel)) {
            return; // The job may destroy the state immediately.
        }
        if (mode == phase::delivered || mode == phase::abandoned) {
            dispose(this);
            return;
        }
        release_counted();
    }

    void release_counted() noexcept {
        if (owners.load(std::memory_order_acquire) == 1 ||
            owners.fetch_sub(1, std::memory_order_acq_rel) == 1) {
            dispose(this);
        }
    }

    static bool completed(phase mode) noexcept {
        return mode == phase::ready || mode == phase::delivered;
    }

    bool ready() const noexcept { return completed(status.load(std::memory_order_acquire)); }

    bool subscribe(phase mode) {
        auto expected = status.load(std::memory_order_acquire);
        if ((expected == phase::pending || expected == phase::queued) &&
            status.compare_exchange_strong(expected, mode, std::memory_order_acq_rel)) {
            return true;
        }
        if (!completed(expected)) {
            throw std::logic_error("future already has a waiter");
        }
        return false;
    }

    T take() {
        if (error) {
            std::rethrow_exception(error);
        }
        if (!value) {
            throw std::future_error(std::future_errc::broken_promise);
        }
        if constexpr (!std::is_void_v<T>) {
            return std::move(*value);
        }
    }

    void forward() noexcept {
        try {
            if constexpr (std::is_void_v<T>) {
                take();
                bridge->set_value();
            } else {
                bridge->set_value(take());
            }
        } catch (...) {
            bridge->set_exception(std::current_exception());
        }
        bridge.reset();
    }

    std::coroutine_handle<> finish_job() noexcept {
        auto mode = status.load(std::memory_order_acquire);
        if (mode == phase::local_waiter) {
            // Both owners are on this worker. The suspended consumer takes
            // sole ownership and may run next only when nobody is ahead of it.
            status.store(phase::delivered, std::memory_order_release);
            return home->schedule(*continuation);
        }
        if (mode == phase::queued &&
            status.compare_exchange_strong(mode, phase::delivered, std::memory_order_acq_rel)) {
            return std::noop_coroutine(); // No further access after handing off.
        }
        if (mode == phase::abandoned) {
            dispose(this);
        } else {
            // A waiter registered before the CAS, possibly on another shard.
            publish();
            release_counted();
        }
        return std::noop_coroutine();
    }

    void publish() noexcept {
        switch (status.exchange(phase::ready, std::memory_order_acq_rel)) {
        case phase::blocked:
            signal.release();
            break;
        case phase::suspended:
            if (home == current_worker) {
                home->ready.push(*continuation);
            } else {
                resume_on(*home, *continuation);
            }
            break;
        case phase::forwarded:
            forward();
            break;
        default:
            break;
        }
    }
};

struct release_state {
    template <class State>
    void operator()(State* state) const noexcept {
        state->release();
    }
};

template <class T>
using state_owner = std::unique_ptr<result_state<T>, release_state>;

template <class State, class... Args>
std::unique_ptr<State, release_state> make_state(Args&&... args) {
    auto* storage = future_resource();
    State* item;
    if (storage) {
        auto* block = static_cast<State*>(storage->allocate<State>());
        try {
            item = std::construct_at(block, std::forward<Args>(args)...);
        } catch (...) {
            storage->deallocate(block);
            throw;
        }
    } else {
        item = new State(std::forward<Args>(args)...);
    }
    item->storage = storage;
    item->dispose = [](typename State::state_type* state) noexcept {
        auto* object = static_cast<State*>(state);
        if (auto* pool = state->storage) {
            std::destroy_at(object);
            pool->deallocate(object);
        } else {
            delete object;
        }
    };
    return std::unique_ptr<State, release_state>{item};
}
} // namespace detail

// Single consumer. A coroutine waiting for a result resumes on the original shard.
template <class T>
class future {
    using phase = detail::phase;
    using state_type = detail::result_state<T>;
    detail::state_owner<T> state_;
    friend class promise<T>;
    friend class scheduler;
    explicit future(state_type& state) noexcept : state_(&state) {}

    state_type& state() const {
        if (!state_) {
            throw std::future_error(std::future_errc::no_state);
        }
        return *state_;
    }

    static void check_blocking() {
        if (detail::on_worker()) {
            throw std::logic_error("use co_await on an unfinished future inside a shard");
        }
    }

public:
    future() noexcept = default;
    future(future&&) noexcept = default;
    future& operator=(future&&) noexcept = default;

    [[nodiscard]] bool valid() const noexcept { return static_cast<bool>(state_); }
    [[nodiscard]] bool is_ready() const { return state().ready(); }

    void wait() const {
        auto& s = state();
        if (s.ready()) {
            return;
        }
        check_blocking();
        for (unsigned i = 0; i < 64; ++i) {
            if (s.ready()) {
                return;
            }
            detail::relax_cpu();
        }
        if (s.subscribe(phase::blocked)) {
            s.signal.acquire();
        }
    }

    template <class Clock, class Duration>
    std::future_status wait_until(std::chrono::time_point<Clock, Duration> deadline) const {
        auto& s = state();
        if (s.ready()) {
            return std::future_status::ready;
        }
        if (deadline <= Clock::now()) {
            return std::future_status::timeout;
        }
        check_blocking();
        if (s.subscribe(phase::blocked) && !s.signal.try_acquire_until(deadline)) {
            auto blocked = phase::blocked;
            if (s.status.compare_exchange_strong(blocked, phase::pending)) {
                return std::future_status::timeout;
            }
        }
        return std::future_status::ready;
    }

    template <class Rep, class Period>
    std::future_status wait_for(std::chrono::duration<Rep, Period> timeout) const {
        return wait_until(std::chrono::steady_clock::now() + timeout);
    }

    T get() {
        wait();
        return std::exchange(state_, {})->take();
    }

    bool await_ready() const { return is_ready(); }

    template <class P>
    bool await_suspend(std::coroutine_handle<P> current) {
        auto& s = state();
        auto& local = detail::here();
        ++local.suspended;
        s.continuation = &current.promise().node;
        if (s.home == &local) {
            // The producer cannot run until this coroutine suspends.
            s.status.store(phase::local_waiter, std::memory_order_relaxed);
            return true;
        }
        s.home = &local;
        if (s.subscribe(phase::suspended)) {
            return true;
        }
        --local.suspended;
        s.continuation = nullptr;
        return false;
    }

    T await_resume() {
        if (state().continuation) {
            --state_->home->suspended;
        }
        // await_ready, a failed subscription or the resume queue already
        // synchronized with publish. Never enter the blocking wait path here.
        return std::exchange(state_, {})->take();
    }

    // Pay for a standard shared state only when the caller explicitly needs one.
    operator std::future<T>() && {
        auto& s = state();
        s.bridge = std::make_unique<std::promise<T>>();
        auto result = s.bridge->get_future();
        if (!s.subscribe(phase::forwarded)) {
            s.forward();
        }
        state_.reset();
        return result;
    }

    std::shared_future<T> share() {
        std::future<T> standard = std::move(*this);
        return standard.share();
    }
};

template <class T>
class promise {
    using state_type = detail::result_state<T>;
    detail::state_owner<T> state_ = detail::make_state<state_type>();
    bool retrieved_ = false;

    state_type& state() const {
        if (!state_) {
            throw std::future_error(std::future_errc::no_state);
        }
        return *state_;
    }
    state_type& writable() const {
        auto& s = state();
        if (s.ready()) {
            throw std::future_error(std::future_errc::promise_already_satisfied);
        }
        return s;
    }

public:
    promise() = default;
    promise(promise&&) noexcept = default;
    promise& operator=(promise&& other) noexcept {
        promise incoming{std::move(other)};
        state_.swap(incoming.state_);
        std::swap(retrieved_, incoming.retrieved_);
        return *this;
    }
    ~promise() {
        if (auto* s = state_.release()) {
            if (!s->ready()) {
                s->publish();
            }
            s->release_counted();
        }
    }

    [[nodiscard]] future<T> get_future() {
        (void)state();
        if (std::exchange(retrieved_, true)) {
            throw std::future_error(std::future_errc::future_already_retrieved);
        }
        // A manual promise starts with one owner. The Future cannot escape
        // until this store has completed.
        state_->owners.store(2, std::memory_order_relaxed);
        return future<T>{*state_};
    }

    template <class U>
        requires(!std::is_void_v<T> && std::is_constructible_v<T, U &&>)
    void set_value(U&& value) {
        auto& s = writable();
        s.value.emplace(std::forward<U>(value));
        s.publish();
    }

    void set_value()
        requires std::is_void_v<T>
    {
        auto& s = writable();
        s.value.emplace(true);
        s.publish();
    }

    void set_exception(std::exception_ptr error) {
        auto& s = writable();
        if (!error) {
            throw std::invalid_argument("empty exception");
        }
        s.error = std::move(error);
        s.publish();
    }
};

} // namespace okonomiyaki::runtime
