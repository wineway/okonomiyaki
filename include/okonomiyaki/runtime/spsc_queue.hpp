#pragma once

#include <okonomiyaki/runtime/task.hpp>

#include <algorithm>
#include <bit>
#include <concepts>
#include <coroutine>
#include <cstddef>
#include <exception>
#include <memory>
#include <memory_resource>
#include <new>
#include <optional>
#include <span>
#include <stdexcept>
#include <type_traits>
#include <utility>

namespace okonomiyaki::runtime {
namespace detail {

enum class spsc_action { push, pop, pop_into, peek_batch };

// A span must traverse one T array. The byte array provides storage for
// that array without default-constructing any of its elements.
template <class T, std::size_t Capacity>
class spsc_storage {
    using array_type = T[Capacity];
    alignas(T) std::byte bytes_[sizeof(array_type)];

public:
    T* data() noexcept { return *std::launder(reinterpret_cast<array_type*>(bytes_)); }
    static constexpr std::size_t size() noexcept { return Capacity; }
};

template <class T>
class spsc_storage<T, std::dynamic_extent> {
    std::pmr::polymorphic_allocator<T> allocator_;
    std::size_t size_;
    T* data_;

public:
    spsc_storage(std::size_t size, std::pmr::memory_resource* resource)
        : allocator_(resource), size_(size) {
        if (!size) {
            throw std::invalid_argument("SPSC queue capacity must be positive");
        }
        data_ = allocator_.allocate(size);
    }
    spsc_storage(const spsc_storage&) = delete;
    spsc_storage& operator=(const spsc_storage&) = delete;
    ~spsc_storage() { allocator_.deallocate(data_, size_); }

    T* data() noexcept { return data_; }
    std::size_t size() const noexcept { return size_; }
};

// Keep a batch reader linked even after enqueueing it. If the queue dies
// before the reader runs, its queued resumption must return an empty span.
template <class Queue>
struct spsc_batch_waiter {
    Queue* queue;
    ready_node* node = nullptr;

    explicit spsc_batch_waiter(Queue& q) noexcept : queue(&q) {}

    void wake() noexcept {
        if (auto* ready = std::exchange(node, nullptr)) {
            --dispatcher.suspended;
            dispatcher.enqueue(*ready);
        }
    }
};

// A waiter needs its queue only until it parks. The peer completes the
// transfer and schedules the caller, which may outlive the queue.
template <class Queue>
struct spsc_waiter {
    std::optional<typename Queue::value_type> value;
    union {
        Queue* queue;
        ready_node* node;
    };

    explicit spsc_waiter(Queue& q) noexcept : queue(&q) {}

    void wake() noexcept {
        auto* ready = node;
        queue = nullptr; // On resumption only the completed result is valid.
        --dispatcher.suspended;
        dispatcher.enqueue(*ready);
    }
};

// Keep a lazy operation small. Only a push owns a payload. When awaited,
// transfer directly from the operation or move into the suspended frame.
template <class Queue, spsc_action Action>
class [[nodiscard]] spsc_operation final {
    friend Queue;
    using T = typename Queue::value_type;
    struct no_output {};
    using output = std::conditional_t<Action == spsc_action::pop_into, T*, no_output>;
    using argument = std::conditional_t<Action == spsc_action::push, T, output>;
    Queue* queue_;
    [[no_unique_address]] argument arg_;

    template <class... Args>
    explicit spsc_operation(Queue& q, Args&&... args)
        : queue_(&q), arg_(std::forward<Args>(args)...) {}

    // Passing a small aggregate by value lets GCC combine the stores that
    // build a packet. Larger packets pay for an extra copy. Keep explicit
    // constructors on the forwarding path. See benchmarks/compare/spsc_queue.md.
    explicit spsc_operation(Queue& q, T value) noexcept
        requires(Action == spsc_action::push && std::is_aggregate_v<T> &&
                 std::is_trivially_copyable_v<T> && sizeof(T) > sizeof(void*) && sizeof(T) <= 128)
        : queue_(&q), arg_(std::move(value)) {}

    // Keep a small result in the waiter. For larger or non-trivial values,
    // read the ring directly into the return object when the pop is ready.
    static constexpr bool small_result =
        Action == spsc_action::pop && std::is_trivially_copyable_v<T> && sizeof(T) <= sizeof(void*);
    static constexpr bool batch = Action == spsc_action::peek_batch;

    struct awaiter {
        std::conditional_t<batch, spsc_batch_waiter<Queue>, spsc_waiter<Queue>> state;
        [[no_unique_address]] output out;

        awaiter(Queue& q, argument&& arg) noexcept : state(q) {
            if constexpr (Action == spsc_action::push) {
                if (q.send(std::move(arg), state)) {
                    state.queue = nullptr;
                }
            } else if constexpr (Action == spsc_action::pop_into) {
                out = arg;
            } else if constexpr (small_result) {
                if (q.receive(state.value) || q.closed()) {
                    state.queue = nullptr;
                }
            }
        }

        bool await_ready() const noexcept {
            if constexpr (Action == spsc_action::push || small_result) {
                return !state.queue;
            } else {
                return !state.queue->empty() || state.queue->closed();
            }
        }

        template <class P>
        void await_suspend(std::coroutine_handle<P> caller) {
            // No other task can run on this shard between the check and parking.
            if (state.queue->waiter_) [[unlikely]] {
                throw std::logic_error("SPSC queue already has a waiter on this side");
            }
            if constexpr (batch) {
                state.queue->batch_waiter_ = &state;
            } else {
                state.queue->waiter_ = &state;
            }
            state.node = &caller.promise().node;
            ++dispatcher.suspended;
#ifdef OKONOMIYAKI_ENABLE_COROUTINE_STACK
            dispatcher.set_current(nullptr);
#endif
        }

#ifdef OKONOMIYAKI_ENABLE_COROUTINE_CALLERS
        [[gnu::always_inline]]
#endif
        auto await_resume() noexcept {
#ifdef OKONOMIYAKI_ENABLE_COROUTINE_CALLERS
            dispatcher.mark_resumed();
#endif
            if constexpr (batch) {
                if (!state.queue) {
                    return std::span<T>{};
                }
                state.queue->batch_waiter_ = nullptr;
                return state.queue->front_batch();
            } else if constexpr (Action == spsc_action::push) {
                return !state.value.has_value();
            } else if constexpr (Action == spsc_action::pop_into) {
                if (state.queue) {
                    return state.queue->receive(*out);
                }
                if (!state.value) {
                    return false;
                }
                *out = std::move(*state.value);
                return true;
            } else if constexpr (small_result) {
                return std::move(state.value);
            } else {
                std::optional<T> result;
                if (state.queue) {
                    state.queue->receive(result);
                } else if (state.value) {
                    result.emplace(std::move(*state.value));
                }
                return result;
            }
        }
    };

public:
    spsc_operation(spsc_operation&& other) noexcept
        : queue_(std::exchange(other.queue_, nullptr)), arg_(std::move(other.arg_)) {}

    [[gnu::always_inline]] auto prepare() && {
        auto* q = std::exchange(queue_, nullptr);
        if (!q) [[unlikely]] {
            throw std::logic_error("SPSC operation was already consumed");
        }
        q->check_owner();
        if constexpr (Action != spsc_action::push) {
            if (q->batch_waiter_) [[unlikely]] {
                throw std::logic_error("SPSC queue already has a waiting batch reader");
            }
        }
        return awaiter{*q, std::move(arg_)};
    }
};
} // namespace detail

// One producer and one consumer on the same shard. A positive capacity
// means only one end can be parked at a time, either empty or full.
template <class T, std::size_t Capacity = std::dynamic_extent>
class spsc_queue {
    static_assert(Capacity > 0);
    static_assert(std::is_nothrow_move_constructible_v<T> && std::is_nothrow_destructible_v<T>);

    using sender = detail::spsc_operation<spsc_queue, detail::spsc_action::push>;
    using receiver = detail::spsc_operation<spsc_queue, detail::spsc_action::pop>;
    using into = detail::spsc_operation<spsc_queue, detail::spsc_action::pop_into>;
    using batch_reader = detail::spsc_operation<spsc_queue, detail::spsc_action::peek_batch>;
    friend sender;
    friend receiver;
    friend into;
    friend batch_reader;
    using waiter = detail::spsc_waiter<spsc_queue>;
    static constexpr bool dynamic = Capacity == std::dynamic_extent;
    detail::spsc_storage<T, Capacity> slots_;
    std::size_t head_ = 0;
    std::size_t size_ = 0;
    detail::worker_context* owner_ = detail::dispatcher.worker;
    waiter* waiter_ = nullptr;
    // A queued reader can coexist with a producer that has filled the ring
    // and parked since waking that reader.
    detail::spsc_batch_waiter<spsc_queue>* batch_waiter_ = nullptr;
    std::size_t exposed_ = 0;
    bool closed_ = false;
    const bool uses_arena_ = dynamic && owner_ != nullptr;

    static std::pmr::memory_resource* resource() noexcept {
        if (auto* storage = detail::current_storage()) {
            return &storage->arena();
        }
        return std::pmr::get_default_resource();
    }

    [[gnu::cold]] void bind() {
        if (owner_) {
            throw std::logic_error("SPSC queue belongs to another shard");
        }
        owner_ = &detail::here(); // Constructed outside a worker. Bind on first use.
    }

    void check_owner() {
        if (!owner_ || owner_ != detail::dispatcher.worker) [[unlikely]] {
            bind();
        }
    }

    // Claim the transfer before calling a user move constructor or destructor.
    // A close() from that code must not wake the same peer a second time.
    waiter* take_waiter() noexcept {
        // Avoid a store on every buffered push and pop.
        if (!waiter_) {
            return nullptr;
        }
        return std::exchange(waiter_, nullptr);
    }

    void finish() noexcept {
        closed_ = true;
        if (auto* peer = take_waiter()) {
            peer->wake();
        }
        if (batch_waiter_) {
            batch_waiter_->wake();
        }
    }

    std::size_t wrap(std::size_t i) const noexcept {
        if constexpr (!dynamic && std::has_single_bit(Capacity)) {
            return i & (Capacity - 1);
        }
        return i < capacity() ? i : i - capacity();
    }

    void append(T&& value) noexcept {
        std::construct_at(slots_.data() + wrap(head_ + size_), std::move(value));
        ++size_;
    }

    std::span<T> front_batch() noexcept {
        exposed_ = std::min(size_, capacity() - head_);
        return {slots_.data() + head_, exposed_};
    }

    // All n elements are contiguous. Publish the new head once per batch.
    void discard(std::size_t n) noexcept {
        std::destroy_n(slots_.data() + head_, n);
        head_ = wrap(head_ + n);
        size_ -= n;
    }

    void refill(waiter* peer) noexcept {
        if (peer) [[unlikely]] {
            // A single producer can have at most one pending push.
            append(std::move(*peer->value));
            peer->value.reset();
            peer->wake();
        }
    }

    // Return true if the push can complete without suspending.
    bool send(T&& value, waiter& from) noexcept {
        if (closed_ || full()) [[unlikely]] {
            // Only a blocked or rejected sender retains its payload. A move
            // constructor can call close(), so check again before parking.
            from.value.emplace(std::move(value));
            return closed_;
        }
        if (auto* peer = take_waiter()) [[unlikely]] {
            // Empty queue with a parked consumer. Bypass the ring.
            peer->value.emplace(std::move(value));
            peer->wake();
        } else {
            append(std::move(value));
            if (size_ == 1 && batch_waiter_) {
                batch_waiter_->wake();
            }
        }
        return true;
    }

    // Return true if a value was written to the caller or its optional.
    template <class Output>
    bool receive(Output& to) noexcept {
        if (empty()) [[unlikely]] {
            return false;
        }
        auto* peer = take_waiter();
        exposed_ = 0; // A single pop ends any previous batch.
        auto& front = slots_.data()[head_];
        if constexpr (std::same_as<Output, T>) {
            to = std::move(front);
        } else {
            to.emplace(std::move(front));
        }
        discard(1);
        refill(peer);
        return true;
    }

public:
    using value_type = T;

    spsc_queue()
        requires(!dynamic)
    = default;
    explicit spsc_queue(std::size_t capacity)
        requires(dynamic)
        : slots_(capacity, resource()) {}
    spsc_queue(const spsc_queue&) = delete;
    spsc_queue& operator=(const spsc_queue&) = delete;

    ~spsc_queue() {
        if ((waiter_ || batch_waiter_ || uses_arena_) && owner_ != detail::dispatcher.worker) {
            std::terminate();
        }
        finish();
        if (batch_waiter_) {
            batch_waiter_->queue = nullptr;
        }
        while (!empty()) {
            discard(std::min(size_, capacity() - head_));
        }
    }

    [[nodiscard]] std::size_t capacity() const noexcept { return slots_.size(); }
    [[nodiscard]] std::size_t size() const noexcept { return size_; }
    [[nodiscard]] bool empty() const noexcept { return size_ == 0; }
    [[nodiscard]] bool full() const noexcept { return size_ == capacity(); }
    [[nodiscard]] bool closed() const noexcept { return closed_; }

    // Operations are lazy. The sender owns its argument before co_await.
    template <class U = T>
        requires std::constructible_from<T, U&&>
    [[nodiscard]] auto push(U&& value) & {
        return sender{*this, std::forward<U>(value)};
    }

    [[nodiscard]] auto pop() & { return receiver{*this}; }

    // The destination must outlive the await. A closed, drained queue
    // returns false without modifying it.
    [[nodiscard]] auto pop(T& out) &
        requires std::is_nothrow_move_assignable_v<T>
    {
        return into{*this, std::addressof(out)};
    }

    // Borrow the contiguous prefix. Only a closed, drained queue returns
    // an empty span. Pushing and closing do not invalidate the borrowed data.
    [[nodiscard]] auto peek_batch() & { return batch_reader{*this}; }

    // Subsequent pushes cannot extend the range the reader has seen.
    void consume(std::size_t n) & {
        check_owner();
        if (n > exposed_) [[unlikely]] {
            throw std::out_of_range("SPSC consume exceeds the current batch");
        }
        if (n) {
            auto* peer = take_waiter();
            exposed_ -= n;
            discard(n);
            refill(peer);
        }
    }

    void close() {
        check_owner();
        finish();
    }
};
} // namespace okonomiyaki::runtime
