#pragma once

#include <okonomiyaki/runtime/task.hpp>

#include <array>
#include <concepts>
#include <cstddef>
#include <memory>
#include <ranges>
#include <tuple>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

namespace okonomiyaki::runtime {
namespace detail {

template <class T>
struct all_item<task<T>> {
    using value_type = T;
    static constexpr bool local = true;

    static T take(task<T>& t) { return t.await_resume(); }
};

template <class T>
struct all_item<future<T>> {
    using value_type = T;
    static constexpr bool local = false;

    static auto* state(future<T>& f) noexcept { return f.state_.get(); }

    // Readiness was acquired by the scan or the wakeup. The group owns
    // the state until its inputs are destroyed, even when a move throws.
    static T take(future<T>& f) { return f.state().take(); }
};

template <class I>
concept all_input = requires { typename all_item<I>::value_type; };

template <class I>
using all_value = typename all_item<I>::value_type;

template <class I>
all_value<I> take_item(I& item) {
    return all_item<I>::take(item);
}

template <class I>
auto tuple_item(I& item) {
    if constexpr (std::is_void_v<all_value<I>>) {
        take_item(item);
        return std::monostate{};
    } else {
        return take_item(item);
    }
}

// Read in input order only after the last completion. An exception (including
// a throwing move) can now unwind without leaving a live child behind.
template <class... I>
auto collect_all(std::tuple<I...>& items) {
    return std::apply(
        [](auto&... item) {
            if constexpr ((std::is_void_v<all_value<I>> && ...)) {
                (take_item(item), ...);
            } else {
                return std::tuple<decltype(tuple_item(item))...>{tuple_item(item)...};
            }
        },
        items);
}

template <class I, std::size_t N>
auto collect_all(std::array<I, N>& items) {
    using T = all_value<I>;
    if constexpr (std::is_void_v<T>) {
        for (auto& item : items) {
            take_item(item);
        }
    } else if constexpr (std::is_trivially_default_constructible_v<T> &&
                         std::is_trivially_move_assignable_v<T>) {
        std::array<T, N> result;
        for (std::size_t i = 0; i < N; ++i) {
            result[i] = take_item(items[i]);
        }
        return result;
    } else {
        return [&]<std::size_t... K>(std::index_sequence<K...>) {
            return std::array<T, N>{take_item(items[K])...};
        }(std::make_index_sequence<N>{});
    }
}

template <class I, class A>
auto collect_all(std::vector<I, A>& items) {
    using T = all_value<I>;
    if constexpr (std::is_void_v<T>) {
        for (auto& item : items) {
            take_item(item);
        }
    } else {
        using allocator = typename std::allocator_traits<A>::template rebind_alloc<T>;
        std::vector<T, allocator> result(allocator{items.get_allocator()});
        result.reserve(items.size());
        for (auto& item : items) {
            result.push_back(take_item(item));
        }
        return result;
    }
}

struct future_cursor : queued_entry {
    std::size_t index = 0;
};

template <class Collection>
struct all_traits {
    static constexpr bool sequence = true;
    static constexpr bool tasks = all_item<typename Collection::value_type>::local;
    static constexpr bool futures = !tasks;
};

template <class... I>
struct all_traits<std::tuple<I...>> {
    static constexpr bool sequence = false;
    static constexpr bool tasks = (all_item<I>::local || ...);
    static constexpr bool futures = (!all_item<I>::local || ...);
};

// A local child points its existing root completion at the group in the
// parent's frame. Only the parent's worker touches the count or child frames.
// A group with Futures additionally owns one reusable inbox/ready node.
template <class Inputs>
class [[nodiscard]] when_all_awaiter final
    : private std::conditional_t<all_traits<Inputs>::futures, future_cursor, root_completion> {
    using traits = all_traits<Inputs>;
    Inputs inputs_;
    ready_node* parent_ = nullptr;
    std::size_t remaining_ = 0;

    static std::coroutine_handle<> finish_child(root_completion* owner,
                                                std::coroutine_handle<>) noexcept {
        auto& group = *static_cast<when_all_awaiter*>(owner);
        if (--group.remaining_ == 0) {
            return dispatcher.schedule(*group.parent_);
        }
        return std::noop_coroutine();
    }

    void prepare(ready_queue& batch) {
        auto add = [&]<class I>(I& item) {
            if constexpr (all_item<I>::local) {
                if (!item.handle_ || item.handle_.promise().started()) [[unlikely]] {
                    throw_consumed_task();
                }
                auto& child = item.handle_.promise();
                child.destination = static_cast<root_completion*>(this);
#ifdef OKONOMIYAKI_ENABLE_COROUTINE_STACK
                child.node.parent = parent_;
#endif
                batch.append({&child.node, &child.node});
                ++remaining_;
            }
        };
        if constexpr (traits::sequence) {
            for (auto& item : inputs_) {
                add(item);
            }
        } else {
            std::apply([&](auto&... item) { (add(item), ...); }, inputs_);
        }
    }

    // Published work runs independently of its consumer. Observe one pending
    // Future at a time and skip any that completed in the meantime. Even local
    // producers must enqueue this callback: it has no coroutine handle.
    template <class I>
    bool visit(I& item, bool initial) noexcept {
        if constexpr (all_item<I>::local) {
            ++this->index;
            return false;
        } else {
            auto* state = all_item<I>::state(item);
            if (!state || state->ready()) {
                ++this->index;
                return false; // Report no_state in input order in collect_all.
            }
            if (initial && state->home == dispatcher.worker && dispatcher.ready.tail) {
                // Give already queued producers one turn before subscribing.
                // Recheck the same Future once, even when it suspended for I/O.
                dispatcher.enqueue(*this);
                return true;
            }
            ++this->index;
            state->continuation = this;
            if (state->home == dispatcher.worker) {
                // Like a direct await, publication on this worker cannot race
                // registration. Use suspended to enqueue the callback.
                state->status.store(phase::suspended, std::memory_order_relaxed);
                return true;
            }
            state->home = dispatcher.worker;
            if (state->subscribe(phase::suspended)) {
                return true;
            }
            state->continuation = nullptr;
            return false;
        }
    }

    bool wait_next(bool initial) noexcept {
        if constexpr (traits::sequence) {
            while (this->index < inputs_.size()) {
                if (visit(inputs_[this->index], initial)) {
                    return true;
                }
            }
            return false;
        } else {
            return [&]<std::size_t... K>(std::index_sequence<K...>) {
                return ((K == this->index && visit(std::get<K>(inputs_), initial)) || ...);
            }(std::make_index_sequence<std::tuple_size_v<Inputs>>{});
        }
    }

    static void advance(queued_entry* entry) noexcept {
        auto& group = *static_cast<when_all_awaiter*>(entry);
        if (!group.wait_next(false)) {
            --dispatcher.suspended;
            if (!traits::tasks || --group.remaining_ == 0) {
                // This queued callback already took the parent's FIFO turn.
                // Resumption can destroy the group, so don't touch it again.
#ifdef OKONOMIYAKI_ENABLE_COROUTINE_STACK
                dispatcher.set_current(group.parent_);
#endif
                group.parent_->handle.resume();
            }
        }
    }

public:
    template <class... I>
        requires std::constructible_from<Inputs, I&&...>
    explicit when_all_awaiter(I&&... input) noexcept : inputs_(std::move(input)...) {}

    // The intrusive node only becomes live in await_suspend. Never move its
    // link (which can contain an atomic) with the unstarted inputs.
    when_all_awaiter(when_all_awaiter&& other) noexcept : inputs_(std::move(other.inputs_)) {}

    bool await_ready() const noexcept {
        if constexpr (traits::sequence) {
            return inputs_.empty();
        } else {
            return std::tuple_size_v<Inputs> == 0;
        }
    }

    template <class P>
    bool await_suspend(std::coroutine_handle<P> caller) {
        (void)here();
        parent_ = &caller.promise().node;
        ready_queue batch;
        if constexpr (traits::tasks) {
            this->complete = &finish_child;
            prepare(batch); // Publish nothing if a task was already consumed.
        }
        if constexpr (traits::futures) {
            this->launch = &advance;
            const bool pending = wait_next(true);
            if (pending) {
                ++dispatcher.suspended;
#ifdef OKONOMIYAKI_ENABLE_COROUTINE_STACK
                if constexpr (!traits::tasks) {
                    dispatcher.set_current(nullptr);
                }
#endif
            }
            if constexpr (!traits::tasks) {
                return pending;
            }
            remaining_ += pending;
        }
        if constexpr (traits::tasks) {
            dispatcher.ready.append(batch);
#ifdef OKONOMIYAKI_ENABLE_COROUTINE_STACK
            dispatcher.set_current(nullptr);
#endif
        }
        return remaining_ != 0;
    }

#ifdef OKONOMIYAKI_ENABLE_COROUTINE_CALLERS
    [[gnu::always_inline]] auto await_resume() {
        dispatcher.mark_resumed();
        return collect_all(inputs_);
    }
#else
    auto await_resume() { return collect_all(inputs_); }
#endif
};
} // namespace detail

// Take ownership now. Lazy children enter the current shard's FIFO together
// when awaited. Futures keep their original execution locations.
template <detail::all_input... I>
[[nodiscard]] auto when_all(I&&... items) noexcept {
    return detail::when_all_awaiter<std::tuple<I...>>{std::move(items)...};
}

template <detail::all_input I, std::size_t N>
[[nodiscard]] auto when_all(std::array<I, N>&& items) noexcept {
    return detail::when_all_awaiter<std::array<I, N>>{std::move(items)};
}

template <detail::all_input I, class A>
[[nodiscard]] auto when_all(std::vector<I, A>&& items) noexcept {
    return detail::when_all_awaiter<std::vector<I, A>>{std::move(items)};
}

// Own the elements of other ranges as well, including temporary views.
template <std::ranges::input_range R>
    requires(!std::is_lvalue_reference_v<R> && detail::all_input<std::ranges::range_value_t<R>> &&
             std::constructible_from<std::ranges::range_value_t<R>,
                                     std::ranges::range_rvalue_reference_t<R>>)
[[nodiscard]] auto when_all(R&& items) {
    std::vector<std::ranges::range_value_t<R>> owned;
    if constexpr (std::ranges::sized_range<R>) {
        owned.reserve(std::ranges::size(items));
    }
    auto pos = std::ranges::begin(items);
    const auto end = std::ranges::end(items);
    for (; pos != end; ++pos) {
        owned.emplace_back(std::ranges::iter_move(pos));
    }
    return when_all(std::move(owned));
}
} // namespace okonomiyaki::runtime
