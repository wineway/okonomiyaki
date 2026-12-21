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

// Each input owns a separate base, even for repeated types. Aggregate
// initialization visits the bases from left to right and destruction visits
// them in reverse, including when a later initializer throws.
template <std::size_t K, class I>
struct all_slot {
    I item;

    all_slot(I&& input) noexcept : item(std::move(input)) {}
    all_slot(all_slot&&) noexcept = default;
    // Memberwise assignment would release the old group from first to last.
    all_slot& operator=(all_slot&&) = delete;
};

template <class Indices, class... I>
struct all_pack;

template <std::size_t... K, class... I>
struct all_pack<std::index_sequence<K...>, I...> : all_slot<K, I>... {
    static constexpr bool tasks = (all_item<I>::local || ...);
    static constexpr bool futures = (!all_item<I>::local || ...);

    static constexpr bool empty() noexcept { return sizeof...(I) == 0; }

    void for_each(auto add) { (add(all_slot<K, I>::item), ...); }

    bool wait_next(std::size_t& index, auto visit) {
        return ((K == index && visit(all_slot<K, I>::item)) || ...);
    }

    auto collect() {
        if constexpr ((std::is_void_v<all_value<I>> && ...)) {
            (take_item(all_slot<K, I>::item), ...);
        } else {
            return std::tuple<decltype(tuple_item(all_slot<K, I>::item))...>{
                tuple_item(all_slot<K, I>::item)...};
        }
    }
};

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

template <class R>
concept all_range = std::ranges::input_range<R> && !std::is_lvalue_reference_v<R> &&
                    all_input<std::ranges::range_value_t<R>> &&
                    std::constructible_from<std::ranges::range_value_t<R>,
                                            std::ranges::range_rvalue_reference_t<R>>;

template <class Collection>
class all_sequence {
    Collection items_;

public:
    static constexpr bool tasks = all_item<typename Collection::value_type>::local;
    static constexpr bool futures = !tasks;

    all_sequence(Collection&& items) noexcept : items_(std::move(items)) {}
    all_sequence(all_sequence&&) noexcept = default;

    // Complete construction before materializing the range. If iteration
    // throws, the destructor also unwinds the partially collected group.
    template <all_range R>
    all_sequence(R&& items) : all_sequence(Collection{}) {
        if constexpr (std::ranges::sized_range<R>) {
            items_.reserve(std::ranges::size(items));
        }
        auto pos = std::ranges::begin(items);
        const auto end = std::ranges::end(items);
        for (; pos != end; ++pos) {
            items_.emplace_back(std::ranges::iter_move(pos));
        }
    }

    ~all_sequence() {
        // Arrays unwind their elements in reverse. A vector's destructor
        // need not, so explicitly pop tasks, including on construction failure.
        if constexpr (tasks && requires { items_.pop_back(); }) {
            while (!items_.empty()) {
                items_.pop_back();
            }
        }
    }

    bool empty() const noexcept { return items_.empty(); }

    void for_each(auto add) {
        for (auto& item : items_) {
            add(item);
        }
    }

    bool wait_next(std::size_t& index, auto visit) {
        while (index < items_.size()) {
            if (visit(items_[index])) {
                return true;
            }
        }
        return false;
    }

    auto collect() { return collect_all(items_); }
};

// A local child points its existing root completion at the group in the
// parent's frame. Only the parent's worker touches the count or child frames.
// A group with Futures additionally owns one reusable inbox/ready node.
template <class Inputs>
class [[nodiscard]] when_all_awaiter final
    : private std::conditional_t<Inputs::futures, future_cursor, root_completion> {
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
                // The parent retains the input frames until the join. Parallel
                // branches must not interleave pushes on the parent's stack.
                child.bind(nullptr);
#ifdef OKONOMIYAKI_ENABLE_COROUTINE_STACK
                child.node.parent = parent_;
#endif
                batch.append({&child.node, &child.node});
                ++remaining_;
            }
        };
        inputs_.for_each(add);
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
        return inputs_.wait_next(this->index, [&](auto& item) { return visit(item, initial); });
    }

    static void advance(queued_entry* entry) noexcept {
        auto& group = *static_cast<when_all_awaiter*>(entry);
        if (!group.wait_next(false)) {
            --dispatcher.suspended;
            if (!Inputs::tasks || --group.remaining_ == 0) {
                // This queued callback already took the parent's FIFO turn.
                // Resumption can destroy the group, so don't touch it again.
                dispatcher.activate(*group.parent_);
                group.parent_->handle.resume();
            }
        }
    }

public:
    explicit when_all_awaiter(Inputs&& inputs) noexcept : inputs_(std::move(inputs)) {}

    bool await_ready() const noexcept { return inputs_.empty(); }

    template <class P>
    bool await_suspend(std::coroutine_handle<P> caller) {
        (void)here();
        parent_ = &caller.promise().node;
        ready_queue batch;
        if constexpr (Inputs::tasks) {
            this->complete = &finish_child;
            prepare(batch); // Publish nothing if a task was already consumed.
        }
        if constexpr (Inputs::futures) {
            this->launch = &advance;
            const bool pending = wait_next(true);
            if (pending) {
                ++dispatcher.suspended;
#ifdef OKONOMIYAKI_ENABLE_COROUTINE_STACK
                if constexpr (!Inputs::tasks) {
                    dispatcher.set_current(nullptr);
                }
#endif
            }
            if constexpr (!Inputs::tasks) {
                return pending;
            }
            remaining_ += pending;
        }
        if constexpr (Inputs::tasks) {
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
        return inputs_.collect();
    }
#else
    auto await_resume() { return inputs_.collect(); }
#endif
};
} // namespace detail

// A single aggregate member permits brace elision for when_all{a(), b()}.
// Parenthesized initialization cannot flatten the pack, so it cannot silently
// change the creation order of stack frames. The queue node lives only in
// the awaiter, which takes ownership even when awaiting a named group.
template <class Inputs>
struct [[nodiscard]] when_all {
    Inputs inputs;

    auto operator co_await() && noexcept {
        return detail::when_all_awaiter<Inputs>{std::move(inputs)};
    }
};

template <detail::all_input... I>
when_all(I&&...) -> when_all<detail::all_pack<std::index_sequence_for<I...>, I...>>;

template <detail::all_input I, std::size_t N>
when_all(std::array<I, N>&&) -> when_all<detail::all_sequence<std::array<I, N>>>;

template <detail::all_input I, class A>
when_all(std::vector<I, A>&&) -> when_all<detail::all_sequence<std::vector<I, A>>>;

template <detail::all_range R>
when_all(R&&) -> when_all<detail::all_sequence<std::vector<std::ranges::range_value_t<R>>>>;
} // namespace okonomiyaki::runtime
