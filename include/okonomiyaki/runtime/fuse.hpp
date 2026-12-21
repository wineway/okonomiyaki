#pragma once

#include <okonomiyaki/runtime/task.hpp>

#include <concepts>
#include <coroutine>
#include <functional>
#include <type_traits>
#include <utility>

namespace okonomiyaki::runtime {
namespace detail {
template <class>
struct fusion_input {};

template <class T>
struct fusion_input<future<T>> {
    using type = T;
};

template <class Factory>
concept future_factory = requires { typename fusion_input<std::invoke_result_t<Factory>>::type; };

// Encode known functions in the type instead of storing function pointers.
template <auto Fn>
inline constexpr auto fusion_fn =
    []<class... Args>(Args&&... args) -> decltype(std::invoke(Fn, std::forward<Args>(args)...)) {
    return std::invoke(Fn, std::forward<Args>(args)...);
};

struct no_step {};

template <class First, class Second>
struct composed_steps {
    [[no_unique_address]] First first;
    [[no_unique_address]] Second second;

    template <class... Args>
    decltype(auto) operator()(Args&&... args) && {
        if constexpr (std::is_void_v<std::invoke_result_t<First, Args...>>) {
            std::invoke(std::move(first), std::forward<Args>(args)...);
            return std::invoke(std::move(second));
        } else {
            return std::invoke(std::move(second),
                               std::invoke(std::move(first), std::forward<Args>(args)...));
        }
    }
};

template <class F, class T>
using step_result = typename std::conditional_t<std::is_void_v<T>, std::invoke_result<F>,
                                                std::invoke_result<F, T>>::type;

// A step consumes its input synchronously. Reject references into a temporary
// and accidental returns of tasks, futures or another deferred operation.
template <class T>
concept step_value =
    !std::is_reference_v<T> && !requires(task<>::promise_type& promise, std::remove_cv_t<T>& v) {
        promise.await_transform(std::move(v));
    };

template <class F, class T>
concept sync_step = step_value<step_result<F, T>>;

template <class Start, class Finish>
struct fused_awaiter {
    // Move the callables into their final home before starting I/O. Both
    // remain alive even if a named operation is destroyed while suspended.
    [[no_unique_address]] Finish finish;
    [[no_unique_address]] Start start;
    std::invoke_result_t<Start> input = std::invoke(std::move(start));

    bool await_ready() const { return input.await_ready(); }

    template <class Promise>
    bool await_suspend(std::coroutine_handle<Promise> parent) {
        return input.await_suspend(parent);
    }

#ifdef OKONOMIYAKI_ENABLE_COROUTINE_CALLERS
    [[gnu::always_inline]]
#endif
    auto await_resume() {
        if constexpr (std::same_as<Finish, no_step>) {
            return input.await_resume();
        } else if constexpr (std::is_void_v<decltype(input.await_resume())>) {
            input.await_resume();
            return std::invoke(std::move(finish));
        } else {
            return std::invoke(std::move(finish), input.await_resume());
        }
    }
};
} // namespace detail

// One lazy Future factory followed by synchronous transformations.
template <class Start, class Finish>
class [[nodiscard]] fused {
    using input_type = typename detail::fusion_input<std::invoke_result_t<Start>>::type;
    using awaiter = detail::fused_awaiter<Start, Finish>;
    [[no_unique_address]] Start start_;
    [[no_unique_address]] Finish finish_;

public:
    using value_type = decltype(std::declval<awaiter&>().await_resume());

    constexpr fused(Start&& start, Finish&& finish)
        : start_(std::move(start)), finish_(std::move(finish)) {}
    fused(fused&&) = default;

    template <detail::sync_step<value_type> Fn>
    constexpr auto then(Fn fn) && {
        if constexpr (std::same_as<Finish, detail::no_step>) {
            return fused<Start, Fn>{std::move(start_), std::move(fn)};
        } else {
            using next = detail::composed_steps<Finish, Fn>;
            return fused<Start, next>{std::move(start_), {std::move(finish_), std::move(fn)}};
        }
    }

    template <auto Fn>
        requires detail::sync_step<decltype((Fn)), value_type>
    constexpr auto then() && {
        return std::move(*this).then(detail::fusion_fn<Fn>);
    }

    // Register the enclosing task itself as the Future's waiter.
    auto operator co_await() && { return awaiter{std::move(finish_), std::move(start_)}; }

    task<value_type> as_task() && { return run(std::move(*this)); }

private:
    // This frame already owns the operation. Await its Future directly so
    // large captures do not need a second slot in the same frame.
    static task<value_type> run(fused operation) {
        if constexpr (std::same_as<Finish, detail::no_step>) {
            co_return co_await std::invoke(std::move(operation.start_));
        } else if constexpr (std::is_void_v<input_type>) {
            co_await std::invoke(std::move(operation.start_));
            co_return std::invoke(std::move(operation.finish_));
        } else {
            auto value = co_await std::invoke(std::move(operation.start_));
            co_return std::invoke(std::move(operation.finish_), std::move(value));
        }
    }
};

template <detail::future_factory Start>
constexpr auto fuse(Start start) {
    return fused<Start, detail::no_step>{std::move(start), {}};
}

template <auto Start>
    requires detail::future_factory<decltype((Start))>
constexpr auto fuse() {
    return fuse(detail::fusion_fn<Start>);
}
} // namespace okonomiyaki::runtime
