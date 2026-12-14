#pragma once

#include <okonomiyaki/runtime/scheduler.hpp>

#include <atomic>
#include <memory>
#include <utility>
#include <vector>

namespace okonomiyaki::runtime::detail {

using message_queue = intrusive_queue<message>;

// Intrusive multi-producer FIFO. Producers reserve a position at the tail,
// then publish the link to that position. The single consumer never spins
// on a producer stopped between those two operations.
class alignas(64) inbox_queue {
    static_assert(std::atomic<ready_node*>::is_always_lock_free);
    static inline constinit ready_node closed_{};
    std::atomic<ready_node*> tail_{nullptr};
    std::atomic<ready_node*> first_{nullptr};

public:
    // Seal only once all work, including suspended waiters, has drained.
    // The same CAS orders the last admission against worker exit.
    bool try_close() noexcept {
        ready_node* empty = nullptr;
        return tail_.compare_exchange_strong(empty, &closed_, std::memory_order_acq_rel);
    }

    // Once reserved, a producer must publish even if shutdown has started.
    ready_node* reserve(ready_node& node, const std::atomic<bool>& accepting, bool resumption) {
        std::construct_at(&node.inbound, nullptr);
        auto* previous = tail_.load(std::memory_order_relaxed);
        do {
            if (previous == &closed_ ||
                (!resumption && !accepting.load(std::memory_order_acquire))) {
                throw std::runtime_error("scheduler is closed");
            }
        } while (!tail_.compare_exchange_weak(previous, &node, std::memory_order_acq_rel,
                                              std::memory_order_relaxed));
        return previous;
    }

    // Return true when the consumer needs a wakeup.
    bool publish(ready_node* previous, ready_node& node) noexcept {
        if (!previous) {
            first_.store(&node, std::memory_order_release);
            return true;
        }
        // A self-link means the consumer stopped at this unfinished link.
        return previous->inbound.exchange(&node, std::memory_order_acq_rel) == previous;
    }

    std::size_t drain(ready_node*& head, ready_queue& ready, std::size_t limit) noexcept {
        if (!head) {
            head = first_.exchange(nullptr, std::memory_order_acquire);
        }
        ready_queue batch{head, nullptr};
        std::size_t count = 0;
        while (head && count < limit) {
            auto* next = head->inbound.load(std::memory_order_acquire);
            if (next == head) {
                break; // Stale wakeup, still waiting for the producer.
            }
            if (!next) {
                auto* last = head;
                if (!tail_.compare_exchange_strong(last, nullptr, std::memory_order_acq_rel)) {
                    // The next producer owns this link. Either see its store
                    // or register for a wakeup before yielding to local work.
                    if (head->inbound.compare_exchange_strong(next, head,
                                                              std::memory_order_acq_rel)) {
                        break;
                    }
                }
            }
            // No producer can touch this node now. Switch back to the plain link.
            batch.tail = head;
            head->next = next;
            head = next;
            ++count;
        }
        if (batch.tail) {
            batch.tail->next = nullptr;
            ready.append(batch);
        }
        return count;
    }
};

// One producer and one consumer per directed link. Publish whole batches
// using a CAS loop. Only the consumer can race publication by detaching.
// Reversing before publication and after detach preserves FIFO across batches
// without allocating extra nodes or following a link owned by the other end.
template <class Node>
class alignas(64) spsc_list {
    std::atomic<Node*> head_{nullptr};
    // Owned only by the consumer. A detached snapshot may span several
    // polls. Its oldest item is not known until the reversal is complete.
    Node* cursor_ = nullptr;
    intrusive_queue<Node> partial_;

    static Node* reverse(Node* first) noexcept {
        Node* result = nullptr;
        while (first) {
            auto* next = first->next;
            first->next = result;
            result = first;
            first = next;
        }
        return result;
    }

public:
    // Publishers only need to know whether the shared list is occupied.
    // After detach they can reuse the ring while the consumer works.
    bool empty() const noexcept { return !head_.load(std::memory_order_acquire); }
    bool reversing() const noexcept { return cursor_ != nullptr; }

    void publish(intrusive_queue<Node> batch) noexcept {
        auto* newest = reverse(batch.head);
        auto* previous = head_.load(std::memory_order_relaxed);
        do {
            batch.head->next = previous;
        } while (!head_.compare_exchange_weak(previous, newest, std::memory_order_release,
                                              std::memory_order_relaxed));
    }

    // Return true if another pass is needed without a new notification.
    template <bool Polling = false>
    bool drain(intrusive_queue<Node>& out) noexcept {
        if constexpr (!Polling) {
            auto* newest = head_.exchange(nullptr, std::memory_order_acq_rel);
            out.append({reverse(newest), newest});
            return false;
        } else {
            if (!cursor_) {
                cursor_ = head_.exchange(nullptr, std::memory_order_acq_rel);
                partial_.tail = cursor_;
            }
            constexpr std::size_t node_budget = 512;
            for (std::size_t i = 0; i < node_budget && cursor_; ++i) {
                auto* item = std::exchange(cursor_, cursor_->next);
                item->next = partial_.head;
                partial_.head = item;
            }
            if (cursor_) {
                return true;
            }
            out.append(std::exchange(partial_, {}));
            // A newer batch may have signalled while we owned this snapshot.
            return !empty();
        }
    }
};

// A ring slot transfers ownership of an entire linked batch. Neither side
// touches the other end's links after publication. Reclaim consumed slots
// with one release store, including when a slice spans the wrap point.
class spsc_channel {
    std::vector<message_queue> slots_;
    alignas(64) std::atomic<std::size_t> read_{0};
    alignas(64) std::atomic<std::size_t> write_{0};
    std::size_t cached_read_ = 0;
    spsc_list<message> overflow_;

    std::size_t next(std::size_t index) const noexcept {
        return index + 1 == slots_.size() ? 0 : index + 1;
    }

    bool try_push(message_queue batch) noexcept {
        const auto index = write_.load(std::memory_order_relaxed);
        const auto end = next(index);
        if (end == cached_read_) {
            cached_read_ = read_.load(std::memory_order_acquire);
            if (end == cached_read_) {
                return false;
            }
        }
        slots_[index] = batch;
        write_.store(end, std::memory_order_release);
        return true;
    }

    template <bool Polling>
    bool drain_ring(message_queue& out) noexcept {
        auto index = read_.load(std::memory_order_relaxed);
        const auto end = write_.load(std::memory_order_acquire);
        if (index != end) {
            std::size_t slots_left = 16;
            do {
                out.append(slots_[index]);
                index = next(index);
            } while (index != end && (!Polling || --slots_left));
            read_.store(index, std::memory_order_release);
        }
        return index != end;
    }

public:
    void initialize(std::size_t capacity) {
        if (capacity >= slots_.max_size()) {
            throw std::length_error("ring capacity too large");
        }
        slots_.resize(capacity + 1);
    }

    void publish(message_queue batch) noexcept {
        if (overflow_.empty() && try_push(batch)) {
            return;
        }
        overflow_.publish(batch);
    }

    template <bool Polling = false>
    bool drain(message_queue& out) noexcept {
        if constexpr (Polling) {
            if (overflow_.reversing()) {
                // Any ring slots published after detach are newer. Revisit
                // them even if their notification has already been consumed.
                return overflow_.drain<true>(out) || drain_ring<true>(out);
            }
        }
        // Snapshot overflow FIRST. While it is non-empty the producer cannot
        // reuse the ring. Detach it only after consuming all older ring slots.
        // A new spill after an empty snapshot signals another poll.
        const bool spilled = !overflow_.empty();
        if (drain_ring<Polling>(out)) {
            return true;
        }
        return spilled && overflow_.drain<Polling>(out);
    }
};

struct channels {
    spsc_channel requests;
    spsc_channel responses;
    spsc_list<ready_node> continuations;
    spsc_list<returned_block> returns;

    template <bool Polling>
    bool collect(message_queue& replies, message_queue& work, ready_queue& ready,
                 intrusive_queue<returned_block>& returned) noexcept {
        // Service all four lanes even when one has used its entire slice.
        bool more = responses.drain<Polling>(replies);
        more |= requests.drain<Polling>(work);
        if ((Polling && continuations.reversing()) || !continuations.empty()) {
            more |= continuations.drain<Polling>(ready);
        }
        if ((Polling && returns.reversing()) || !returns.empty()) {
            more |= returns.drain<Polling>(returned);
        }
        return more;
    }
};

struct outbox {
    message_queue requests;
    message_queue responses;
    ready_queue continuations;
    intrusive_queue<returned_block> returns;
    std::size_t count = 0;
    std::size_t target = 0;
    outbox* next = nullptr;
};

} // namespace okonomiyaki::runtime::detail
