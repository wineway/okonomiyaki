#include <okonomiyaki/runtime/scheduler.hpp>

#include "frame_pool.hpp"
#include "queues.hpp"

#include <algorithm>
#include <atomic>
#include <bit>
#include <stdexcept>
#include <thread>
#include <utility>

namespace okonomiyaki::runtime {
namespace detail {

[[noreturn]] void throw_consumed_task() {
    throw std::logic_error("task was already consumed");
}

[[noreturn]] void throw_no_worker() {
    throw std::logic_error("no active okonomiyaki shard");
}

void apply_placement(const scheduler_options&, std::size_t id);

struct worker_data final : worker_context {
    std::size_t outstanding = 0;
    std::unique_ptr<outbox[]> outboxes;
    outbox* dirty = nullptr;
    message_queue requests;
    message_queue responses;
    ready_node* inbox_head = nullptr;
    bool poll_inbox = false;
    const unsigned remote_signal;
    std::pmr::memory_resource* job_storage = nullptr;
    transport_stats stats;
    // Other shards have not yet published their storage during startup.
    bool retiring = true;
    std::vector<poller> pollers;
    // The owning vector never moves after initialization. Only this list
    // shrinks during shutdown, keeping captures alive for accepted tasks.
    std::vector<poller*> draining;

    worker_data(scheduler* runtime, std::size_t index, unsigned signal)
        : worker_context{runtime, index}, remote_signal(signal) {}

    ~worker_data() {
        // Backends may use this_shard and the local pools in their destructors.
        retiring = true;
        pollers.clear();
        if (storage) {
            storage->clear_frames();
        }
#ifdef OKONOMIYAKI_ENABLE_COROUTINE_STACK
        dispatcher.close_stack();
#endif
        dispatcher = {};
        if (storage) {
            storage->detach();
        }
    }

    void init_pollers(const poller_factory& make_pollers) {
        if (make_pollers) {
            pollers = make_pollers(id);
            draining.reserve(pollers.size());
            for (auto& callback : pollers) {
                if (!callback) {
                    throw std::invalid_argument("empty poller");
                }
                draining.push_back(&callback);
            }
        }
    }

    bool poll() noexcept {
        if (!retiring) [[likely]] {
            for (auto& callback : pollers) {
                callback(poll_phase::running);
            }
            return false;
        }
        std::erase_if(draining, [](poller* callback) {
            return (*callback)(poll_phase::draining) == poll_result::drained;
        });
        return draining.empty();
    }

    bool has_returns() const noexcept { return storage->has_backlog(); }

    static void process_message(message_queue& messages) noexcept {
        auto* item = messages.pop();
#ifdef OKONOMIYAKI_ENABLE_SCHEDULER_PREFETCH
        if (messages.head) {
            __builtin_prefetch(messages.head);
        }
#endif
        item->process(item);
    }

    static void dispatch(ready_node* node) noexcept {
        if (node->handle) [[likely]] {
            dispatcher.activate(*node);
            node->handle.resume();
        } else {
            auto* entry = static_cast<queued_entry*>(node);
            entry->launch(entry);
        }
        dispatcher.chain = nullptr;
    }

    bool empty() const noexcept {
        // A deferred inbox slice already put at least one node on ready.
        return dispatcher.ready.empty() && requests.empty() && responses.empty() && !has_returns();
    }
};

#if !defined(__ELF__)
thread_local constinit dispatch_state dispatcher{};
#endif

worker_data& current() {
    return static_cast<worker_data&>(here());
}

std::pmr::memory_resource* job_resource() noexcept {
    return current().job_storage;
}

void respond(message& job) noexcept {
    dispatcher.worker->owner->send(job.origin, job, true);
}

[[noreturn]] void throw_future_error(std::future_errc error) {
    throw std::future_error(error);
}

void capture_exception(std::exception_ptr& error) noexcept {
    error = std::current_exception();
}

void* allocate_frame(std::size_t bytes) {
    auto* owner = current_storage();
    if (owner) {
        ++owner->slots.misses;
    }
    return new_block(owner, bytes);
}

void free_frame(std::uintptr_t tag, void* frame, std::size_t bytes) noexcept {
    delete_block(reinterpret_cast<shard_storage*>(tag), frame, bytes);
}

void resume_on(worker_context& home, ready_node& node) noexcept {
    if (dispatcher.worker && dispatcher.worker->owner == home.owner) {
        auto& local = current();
        if (local.outboxes) {
            // The suspended waiter keeps its home shard alive until delivery.
            const auto id = home.id;
            local.outboxes[id].continuations.push(node);
            ++local.stats.remote_resumptions;
            local.owner->mark_dirty(local, id);
            return;
        }
    }
    home.owner->post(home.id, node, node, true);
}
} // namespace detail

struct alignas(64) scheduler::shard {
    std::thread worker;
    std::exception_ptr startup_error;
    std::unique_ptr<detail::channels[]> incoming;
    std::atomic<bool> closed{false};
    // Immutable identity for routing escaped blocks while all workers are live.
    detail::shard_storage* storage = nullptr;

    // A promise can be completed without the caller owning the scheduler.
    // Keep the notification target alive until the last such post returns.
    std::atomic<std::size_t> resuming{0};
    detail::inbox_queue inbox;

    // Preserve all reasons if producers race. An external-only submission
    // need not scan the incoming links from every other shard.
    enum signal : unsigned { idle = 0, external = 1, parked = 2, stopping = 4 };
    static constexpr unsigned remote = ~(external | parked | stopping);
    static constexpr std::size_t first_source_bit = std::countr_zero(remote);
    static constexpr std::size_t groups = std::popcount(remote);
    alignas(64) std::atomic<unsigned> event{idle};

    // A full scan is cheaper for small schedulers. On larger ones each
    // sender sets a bit in the same release operation as the wakeup.
    static unsigned signal_for(std::size_t from, std::size_t count) noexcept {
        constexpr std::size_t grouped_threshold = 28;
        return count < grouped_threshold ? remote : 1u << (first_source_bit + from % groups);
    }

    bool wake(unsigned reason = external) noexcept {
        if (event.fetch_or(reason, std::memory_order_release) == parked) {
            event.notify_one();
            return true;
        }
        return false;
    }

    void wait(std::size_t& spins, std::size_t limit, bool reply_burst) noexcept {
        std::size_t i = 0;
        if (reply_burst && event.load(std::memory_order_relaxed) == idle) [[unlikely]] {
            // Let the sender publish more replies before pulling its event
            // line back to this CPU. Charge the pause to the usual spin limit.
            const auto initial = std::min<std::size_t>(32, spins);
            for (; i < initial; ++i) {
                detail::relax_cpu();
            }
        }
        for (; i < spins; ++i) {
            if (event.load(std::memory_order_relaxed) != idle) {
                spins += std::min(spins, limit - spins);
                return;
            }
            detail::relax_cpu();
        }
        unsigned expected = idle;
        if (event.compare_exchange_strong(expected, parked)) {
            spins = std::max(std::min<std::size_t>(32, limit), spins / 2);
            event.wait(parked, std::memory_order_acquire);
        }
    }

    template <bool Polling>
    unsigned collect(detail::worker_data& local, std::size_t count, unsigned reasons) noexcept {
        if (reasons & external) {
            local.poll_inbox = true;
        }
        unsigned pending = idle;
        if (auto sources = reasons & remote; sources && incoming) {
            detail::intrusive_queue<detail::returned_block> returned;
            auto collect_from = [&](std::size_t from) {
                return from != local.id &&
                       incoming[from].collect<Polling>(local.responses, local.requests,
                                                       detail::dispatcher.ready, returned);
            };
            if (sources == remote) {
                // Also used for the unconditional final drain.
                for (std::size_t from = 0; from < count; ++from) {
                    if (collect_from(from)) {
                        pending = remote;
                    }
                }
            } else {
                while (sources) {
                    const auto bit = std::countr_zero(sources);
                    sources &= sources - 1;
                    // All senders sharing this bit must be visited, even
                    // when an earlier member of the group needs more work.
                    for (std::size_t from = bit - first_source_bit; from < count; from += groups) {
                        if (collect_from(from)) {
                            pending |= 1u << bit;
                        }
                    }
                }
            }
            if (!returned.empty()) {
                local.storage->accept(returned);
            }
        }
        return pending;
    }
};

bool detail::shard_storage::return_to_owner(returned_block& item) noexcept {
    auto& local = current();
    auto* runtime = local.owner;
    // A state can outlive its scheduler. Only route to the exact same pool.
    // After acknowledging shutdown peers may already have exited.
    if (!local.outboxes || local.retiring || home_ >= runtime->count_ ||
        runtime->shards_[home_].storage != this) {
        return false;
    }
    local.outboxes[home_].returns.push(item);
    ++local.stats.remote_frees;
    runtime->mark_dirty(local, home_);
    return true;
}

std::size_t this_shard::id() {
    return detail::current().id;
}

std::pmr::memory_resource* this_shard::resource() {
    return &detail::current().storage->arena();
}

memory::arena_stats this_shard::memory_stats() {
    return detail::current().storage->arena().stats();
}

frame_pool_stats this_shard::frame_stats() {
    const auto& slots = detail::here().storage->slots;
    frame_pool_stats stats{slots.hits + slots.misses + slots.stack_frames, slots.hits, 0,
                           slots.stack_allocations, slots.stack_frames};
    for (const auto& bin : slots.bins) {
        stats.cached += bin.count + (bin.first != nullptr);
    }
    return stats;
}

transport_stats this_shard::transport() {
    const auto& local = detail::current();
    auto stats = local.stats;
    stats.task_upstream_allocations = local.storage->job_allocations(stats.requests);
    stats.future_allocations = local.storage->allocations();
    stats.future_upstream_allocations = local.storage->upstream_allocations();
    stats.future_reclaimed = local.storage->reclaimed();
    stats.frames_reclaimed = local.storage->frames_reclaimed();
    return stats;
}

namespace {
std::size_t checked_shard_count(std::size_t count) {
    if (!count || std::cmp_greater(count, std::latch::max())) {
        throw std::invalid_argument("shard count must be positive and fit the startup latch");
    }
    return count;
}
} // namespace

scheduler::scheduler(std::size_t shard_count, scheduler_options options)
    : count_(checked_shard_count(shard_count)), options_(std::move(options)),
      shards_(std::make_unique<shard[]>(count_)), quiescent_(static_cast<std::ptrdiff_t>(count_)) {
    if (options_.batch_size == 0) {
        throw std::invalid_argument("batch_size must be positive");
    }
    if (options_.frame_stack_bytes &&
        (options_.frame_stack_bytes < detail::frame_stack::minimum_size() ||
         options_.frame_stack_bytes > options_.memory_per_shard)) {
        throw std::invalid_argument("frame_stack_bytes must fit a frame and the shard budget");
    }
    if (!options_.inbox_budget || !options_.future_reclaim_budget) {
        throw std::invalid_argument("inbox_budget and future_reclaim_budget must be positive");
    }
    if ((!options_.cpus.empty() && options_.cpus.size() != count_) ||
        (!options_.numa_nodes.empty() && options_.numa_nodes.size() != count_) ||
        (options_.prefer_numa_memory && options_.numa_nodes.empty())) {
        throw std::invalid_argument("placement requires one CPU or NUMA node per shard");
    }
    std::latch started(static_cast<std::ptrdiff_t>(count_));
    try {
        for (std::size_t i = 0; i < count_; ++i) {
            shards_[i].worker = std::thread([this, i, &started] { run(i, started); });
        }
        started.wait();
        for (std::size_t i = 0; i < count_; ++i) {
            if (shards_[i].startup_error) {
                std::rethrow_exception(shards_[i].startup_error);
            }
        }
        start_gate_.count_down();
    } catch (...) {
        // Also release already created workers if thread creation itself failed.
        startup_failed_ = true;
        start_gate_.count_down();
        close_workers();
        throw;
    }
}

scheduler::~scheduler() {
    shutdown();
}

void scheduler::send(std::size_t id, detail::message& item, bool response) noexcept {
    auto& local = detail::current();
    auto& box = local.outboxes[id];
    if (response) {
        box.responses.push(item);
        ++local.stats.responses;
    } else {
        item.origin = local.id;
        box.requests.push(item);
        ++local.outstanding;
        ++local.stats.requests;
    }
    mark_dirty(local, id);
}

void scheduler::mark_dirty(detail::worker_data& local, std::size_t id) noexcept {
    auto& box = local.outboxes[id];
    if (box.count == 0) {
        box.next = local.dirty;
        local.dirty = &box;
    }
    if (++box.count >= options_.batch_size) {
        flush(local);
    }
}

void scheduler::flush(detail::worker_data& local) noexcept {
    while (local.dirty) {
        auto& box = *local.dirty;
        local.dirty = box.next;
        box.count = 0;
        auto& target = shards_[box.target];
        auto& link = target.incoming[local.id];
        if (!box.responses.empty()) {
            link.responses.publish(std::exchange(box.responses, {}));
            ++local.stats.response_batches;
        }
        if (!box.requests.empty()) {
            link.requests.publish(std::exchange(box.requests, {}));
            ++local.stats.request_batches;
        }
        if (!box.continuations.empty()) {
            link.continuations.publish(std::exchange(box.continuations, {}));
            ++local.stats.resumption_batches;
        }
        if (!box.returns.empty()) {
            link.returns.publish(std::exchange(box.returns, {}));
            ++local.stats.free_batches;
        }
        // All lanes are visible before this single release operation. Never
        // skip it based on a stale load of an already posted event.
        ++local.stats.signals;
        local.stats.notifications += target.wake(local.remote_signal);
    }
}

void scheduler::post(std::size_t id, detail::ready_node& first, detail::ready_node& last,
                     bool continuation) {
    auto& target = shards_[id];
    auto* previous = target.inbox.reserve(last, accepting_, continuation);
    if (continuation) {
        target.resuming.fetch_add(1, std::memory_order_relaxed);
    }
    if (target.inbox.publish(previous, first)) {
        target.wake();
    }
    if (continuation) {
        target.resuming.fetch_sub(1, std::memory_order_release);
    }
}

void scheduler::run(std::size_t id, std::latch& started) {
    auto& source = shards_[id];
    detail::worker_data local{this, id, shard::signal_for(id, count_)};
    try {
        detail::apply_placement(options_, id);
        // A forced stack is also available when plain submit() uses the pool.
        // Reserve no memory until a root actually pushes its first frame.
        const auto stack_bytes = options_.frame_stack_bytes
                                     ? options_.frame_stack_bytes
                                     : std::min(options_.memory_per_shard, std::size_t{32 * 1024});
        local.storage =
            new detail::shard_storage(id, options_.memory_per_shard, options_.future_reclaim_budget,
                                      options_.pool_future_states, options_.pool_remote_tasks,
                                      options_.frames_per_size, stack_bytes);
        source.storage = local.storage;
        local.job_storage = local.storage->jobs();
        if (count_ > 1 && options_.ring_capacity) {
            source.incoming = std::make_unique<detail::channels[]>(count_);
            local.outboxes = std::make_unique<detail::outbox[]>(count_);
            for (std::size_t from = 0; from < count_; ++from) {
                if (from != id) {
                    local.outboxes[from].target = from;
                    source.incoming[from].requests.initialize(options_.ring_capacity);
                    source.incoming[from].responses.initialize(options_.ring_capacity);
                }
            }
        }
        detail::dispatcher = {&local};
        detail::dispatcher.default_frame_stack = options_.frame_stack_bytes != 0;
        if (options_.frames_per_size) {
            detail::dispatcher.frame_cache = local.storage;
        }
#ifdef OKONOMIYAKI_ENABLE_COROUTINE_STACK
        detail::dispatcher.open_stack();
#endif
        local.init_pollers(options_.make_pollers);
    } catch (...) {
        source.startup_error = std::current_exception();
    }
    started.count_down();
    start_gate_.wait();
    if (startup_failed_) {
        return;
    }
    local.retiring = false;
    if (!local.pollers.empty()) {
        run_loop<true>(local);
        // Drained and flushed. Keep servicing accepted work until all peers
        // finish draining and the ordinary close conditions are satisfied.
        quiescent_.count_down();
    }
    run_loop<false>(local);
}

template <bool Polling>
void scheduler::run_loop(detail::worker_data& local) noexcept {
    auto& source = shards_[local.id];
    auto& queue = detail::dispatcher;
    auto spins = std::min<std::size_t>(128, options_.spin_limit);
    const auto inbox_budget = options_.inbox_budget;
    constexpr std::size_t quota = 64;
    std::size_t replies = 0;
    unsigned pending = shard::idle;
    for (;;) {
        const auto signalled = source.event.load(std::memory_order_relaxed) != shard::idle;
        if (signalled || (Polling && pending)) {
            auto reasons = signalled ? source.event.exchange(shard::idle, std::memory_order_acquire)
                                     : shard::idle;
            if constexpr (Polling) {
                reasons |= pending;
            }
            pending = source.collect<Polling>(local, count_, reasons);
            if constexpr (Polling) {
                local.stats.remote_deferrals += pending != shard::idle;
            }
            if (reasons & shard::stopping) {
                local.retiring = true;
                if constexpr (!Polling) {
                    quiescent_.count_down();
                }
            }
        }
        // Continue a sliced batch without another notification. A missing
        // link will be signalled by the producer when it is ready.
        if (local.poll_inbox) [[unlikely]] {
            auto n = source.inbox.drain(local.inbox_head, queue.ready, inbox_budget);
            local.stats.inbox_admissions += n;
            local.poll_inbox = local.inbox_head && n == inbox_budget;
            local.stats.inbox_deferrals += local.poll_inbox;
        }
        local.storage->poll_returns();
        if (!Polling && local.empty()) {
            if (source.closed.load(std::memory_order_acquire) && !queue.suspended &&
                !local.outstanding) {
                source.collect<false>(local, count_, shard::remote);
                if (!local.empty()) {
                    continue; // Apply the same budgets to the final drain.
                }
                if (source.inbox.try_close()) {
                    break;
                }
                // An accepted producer still owes us a link and a wakeup.
            }
            // A large outstanding count alone can just mean slow I/O. Back
            // off once, only after a burst that ran no local continuations.
            source.wait(spins, options_.spin_limit, replies >= 8 && local.outstanding > quota);
            replies = 0;
            continue;
        }
        // Bound each lane independently: a busy sender cannot starve replies,
        // ordinary continuations or the next poll of the external inbox.
        for (replies = 0; replies < quota && !local.responses.empty(); ++replies) {
            detail::worker_data::process_message(local.responses);
            --local.outstanding;
        }
        for (std::size_t i = 0; i < quota && !local.requests.empty(); ++i) {
            detail::worker_data::process_message(local.requests);
        }
        // Finish a full pass even if the first source was busy. Promise
        // completions join the FIFO before this round's ready budget starts.
        const bool drained = Polling && local.poll();
        auto left = quota;
        auto* node = queue.ready.head;
        if (node) {
            replies = 0;
            do {
                if (node == queue.ready.tail) [[unlikely]] {
                    // Only the last node can transfer directly to another turn.
                    queue.ready = {};
                    queue.remaining = left - 1;
                    detail::worker_data::dispatch(node);
                    left = std::exchange(queue.remaining, 0);
                    node = queue.ready.head;
                    if (!node) {
                        break;
                    }
                } else {
                    // Running code can only append. The next peer stays first,
                    // so keep its address and the budget across the call.
                    auto* next = node->next;
#ifdef OKONOMIYAKI_ENABLE_SCHEDULER_PREFETCH
                    __builtin_prefetch(next);
#endif
                    queue.ready.head = next;
                    detail::worker_data::dispatch(node);
                    node = next;
                    --left;
                }
            } while (left);
        }
        // A partial batch must leave before parking or acknowledging shutdown.
        if (local.dirty) {
            flush(local);
        }
        // The normal loop takes whole snapshots. Finish any partial FIFO
        // reversal before switching to it, including during shutdown.
        if (drained && !pending) {
            return;
        }
    }
}

void scheduler::close_workers() noexcept {
    for (std::size_t i = 0; i < count_; ++i) {
        auto& target = shards_[i];
        target.closed.store(true, std::memory_order_release);
        target.wake();
    }
    for (std::size_t i = 0; i < count_; ++i) {
        auto& target = shards_[i];
        if (target.worker.joinable()) {
            target.worker.join();
        }
        // After join no suspended waiter remains to start another post.
        while (target.resuming.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
    }
}

void scheduler::shutdown() {
    if (detail::dispatcher.worker && detail::dispatcher.worker->owner == this) {
        throw std::logic_error("a shard cannot join its own scheduler");
    }
    std::call_once(shutdown_once_, [this] {
        accepting_.store(false, std::memory_order_release);
        for (std::size_t i = 0; i < count_; ++i) {
            shards_[i].wake(shard::stopping);
        }
        // Each sender must finish its last in-flight ring publication before
        // receivers may exit. Continuations still keep their home worker alive.
        quiescent_.wait();
        close_workers();
    });
}

} // namespace okonomiyaki::runtime
