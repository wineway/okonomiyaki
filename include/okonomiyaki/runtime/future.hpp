#pragma once

#include <okonomiyaki/runtime/detail/frame_stack.hpp>

#include <atomic>
#include <cassert>
#include <chrono>
#include <coroutine>
#include <exception>
#include <future>
#include <memory>
#include <semaphore>
#include <stdexcept>
#include <type_traits>
#include <utility>
#include <variant>

namespace okonomiyaki::runtime {

template <class T>
class promise;

namespace detail {
template <class>
struct all_item;

void resume_on(worker_context& home, ready_node& node) noexcept;
[[noreturn]] void throw_future_error(std::future_errc error);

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
    shard_storage* storage;
    void (*dispose)(result_state*) noexcept;
    using result = std::conditional_t<std::is_void_v<T>, std::monostate, T>;
    // An empty chain is also the pending result. A queued job can start
    // using it directly and must finish it before writing its outcome.
    std::variant<frame_chain, result, std::exception_ptr> outcome;

    // A standard promise is only instantiated when converting to std::future.
    struct receiver {
        virtual void deliver(result_state& source) noexcept = 0;
        virtual ~receiver() = default;
    };

    // A single consumer can either suspend or convert its Future, never both.
    // Jobs completed on the submitting worker pre-fill home. Only the
    // consumer can change it before subscribing on a different shard.
    worker_context* home;
    union {
        ready_node* continuation = nullptr;
        receiver* bridge;
    };

    explicit result_state(phase initial = phase::pending, worker_context* worker = nullptr) noexcept
        : status(initial), owners(initial == phase::queued ? 2 : 1), home(worker) {}

    frame_chain* start_chain() noexcept {
        assert(outcome.index() == 0);
        return std::get_if<0>(&outcome);
    }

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

    static void require_completed(phase mode) {
        if (!completed(mode)) {
            throw std::logic_error("future already has a waiter");
        }
    }

    bool subscribe(phase mode) {
        auto expected = status.load(std::memory_order_acquire);
        if ((expected == phase::pending || expected == phase::queued) &&
            status.compare_exchange_strong(expected, mode, std::memory_order_acq_rel)) {
            return true;
        }
        require_completed(expected);
        return false;
    }

    void forward_to(std::unique_ptr<receiver> target) {
        auto expected = status.load(std::memory_order_acquire);
        if (expected == phase::pending || expected == phase::queued) {
            // The producer may consume and destroy the bridge as soon as
            // the CAS succeeds. On failure the consumer still owns it.
            bridge = target.release();
            if (status.compare_exchange_strong(expected, phase::forwarded,
                                               std::memory_order_acq_rel)) {
                return;
            }
            target.reset(bridge);
            continuation = nullptr;
        }
        require_completed(expected);
        target->deliver(*this);
    }

    template <class... Args>
    void store_value(Args&&... args) {
        outcome.template emplace<1>(std::forward<Args>(args)...);
    }

    void store_error(std::exception_ptr error) noexcept {
        outcome.template emplace<2>(std::move(error));
    }

    T take() {
        if (outcome.index() == 1) [[likely]] {
            if constexpr (!std::is_void_v<T>) {
                return std::move(std::get<1>(outcome));
            } else {
                return;
            }
        }
        if (outcome.index() == 2) {
            std::rethrow_exception(std::get<2>(outcome));
        }
        detail::throw_future_error(std::future_errc::broken_promise);
    }

    // Transfer the result and return any same-worker waiter to the caller.
    // After the handoff this state may already have been destroyed.
    ready_node* publish_job() noexcept {
        auto mode = status.load(std::memory_order_acquire);
        if (mode == phase::local_waiter) [[likely]] {
            // Both owners are on this worker. The suspended consumer takes
            // sole ownership. The caller decides when it can run.
            // Only nonlocal waits leave a suspension count for await_resume.
            auto* node = std::exchange(continuation, nullptr);
            status.store(phase::delivered, std::memory_order_release);
            return node;
        }
        if (mode == phase::queued &&
            status.compare_exchange_strong(mode, phase::delivered, std::memory_order_acq_rel)) {
            return nullptr;
        }
        if (mode == phase::abandoned) {
            dispose(this);
        } else {
            // A waiter registered before the CAS, possibly on another shard.
            publish();
            release_counted();
        }
        return nullptr;
    }

    std::coroutine_handle<> finish_job() noexcept {
        if (auto* node = publish_job()) {
            return dispatcher.schedule(*node);
        }
        return std::noop_coroutine();
    }

    void publish() noexcept {
        const auto previous = status.exchange(phase::ready, std::memory_order_acq_rel);
        if (previous != phase::pending) [[unlikely]] {
            notify(previous);
        }
    }

    void notify(phase previous) noexcept {
        switch (previous) {
        case phase::blocked:
            signal.release();
            break;
        case phase::suspended:
            if (home == dispatcher.worker) {
                dispatcher.enqueue(*continuation);
            } else {
                resume_on(*home, *continuation);
            }
            break;
        case phase::forwarded: {
            std::unique_ptr<receiver> target{bridge};
            target->deliver(*this);
            break;
        }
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
    auto* storage = current_storage();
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
    template <class>
    friend struct detail::all_item;
    explicit future(state_type& state) noexcept : state_(&state) {}

    state_type& state() const {
        if (!state_) {
            detail::throw_future_error(std::future_errc::no_state);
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
        using clock = std::chrono::steady_clock;
        const auto now = clock::now();
        if (!(timeout > timeout.zero())) {
            return wait_until(now);
        }
        // Conversion from a coarser clock can overflow even before addition.
        // Round a positive sub-tick wait up and saturate the absolute deadline.
        constexpr auto last = clock::time_point::max();
        clock::duration delay;
        if constexpr (std::is_same_v<decltype(timeout), clock::duration>) {
            delay = timeout;
        } else {
            using ticks = std::chrono::duration<long double, clock::period>;
            const ticks requested{timeout};
            if (requested >= ticks{clock::duration::max()}) {
                return wait_until(last);
            }
            delay = std::chrono::ceil<clock::duration>(requested);
        }
        return wait_until(now >= last - delay ? last : now + delay);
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
        s.continuation = &current.promise().node;
        if (s.home == &local) [[likely]] {
            // This job cannot run until we suspend. Its own queue entry
            // or wait keeps the worker alive, just like a queued child.
            s.status.store(phase::local_waiter, std::memory_order_relaxed);
#ifdef OKONOMIYAKI_ENABLE_COROUTINE_STACK
            detail::dispatcher.set_current(nullptr);
#endif
            return true;
        }
        s.home = &local;
        if (s.subscribe(phase::suspended)) {
            // Only this worker can dispatch the wakeup, after we return.
            ++detail::dispatcher.suspended;
#ifdef OKONOMIYAKI_ENABLE_COROUTINE_STACK
            detail::dispatcher.set_current(nullptr);
#endif
            return true;
        }
        s.continuation = nullptr;
        return false;
    }

#ifdef OKONOMIYAKI_ENABLE_COROUTINE_CALLERS
    [[gnu::always_inline]]
#endif
    T await_resume() {
#ifdef OKONOMIYAKI_ENABLE_COROUTINE_CALLERS
        detail::dispatcher.mark_resumed();
#endif
        if (state().continuation) {
            --detail::dispatcher.suspended;
        }
        // await_ready, a failed subscription or the resume queue already
        // synchronized with publish. Never enter the blocking wait path here.
        return std::exchange(state_, {})->take();
    }

    // Pay for a standard shared state only when the caller explicitly needs one.
    operator std::future<T>() && {
        auto& s = state();
        struct standard_receiver final : state_type::receiver {
            std::promise<T> target;
            void deliver(state_type& source) noexcept override {
                try {
                    if constexpr (std::is_void_v<T>) {
                        source.take();
                        target.set_value();
                    } else {
                        target.set_value(source.take());
                    }
                } catch (...) {
                    target.set_exception(std::current_exception());
                }
            }
        };
        auto bridge = std::make_unique<standard_receiver>();
        auto result = bridge->target.get_future();
        s.forward_to(std::move(bridge));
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
            detail::throw_future_error(std::future_errc::no_state);
        }
        return *state_;
    }
    state_type& writable() const {
        auto& s = state();
        if (s.ready()) {
            detail::throw_future_error(std::future_errc::promise_already_satisfied);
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
            detail::throw_future_error(std::future_errc::future_already_retrieved);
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
        s.store_value(std::forward<U>(value));
        s.publish();
    }

    void set_value()
        requires std::is_void_v<T>
    {
        auto& s = writable();
        s.store_value();
        s.publish();
    }

    void set_exception(std::exception_ptr error) {
        auto& s = writable();
        if (!error) {
            throw std::invalid_argument("empty exception");
        }
        s.store_error(std::move(error));
        s.publish();
    }
};

} // namespace okonomiyaki::runtime
