#pragma once

// The callers build keeps application task factories and their callers
// separate. Let GCC inline the runtime's own helpers as usual, then restore
// the caller's compilation options before any application definitions.
#if defined(OKONOMIYAKI_ENABLE_COROUTINE_CALLERS) && defined(__GNUC__) && !defined(__clang__) &&   \
    defined(__OPTIMIZE__)
#pragma GCC push_options
#pragma GCC optimize("inline")
#define OKONOMIYAKI_RESTORE_CALLER_OPTIONS
#endif

#include <okonomiyaki/memory/shard_resource.hpp>
#include <okonomiyaki/runtime/poller.hpp>
#include <okonomiyaki/runtime/task.hpp>
#include <okonomiyaki/runtime/when_all.hpp>

#include <atomic>
#include <concepts>
#include <cstddef>
#include <functional>
#include <future>
#include <latch>
#include <memory>
#include <memory_resource>
#include <mutex>
#include <optional>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

namespace okonomiyaki::runtime {

namespace detail {
struct worker_data;

template <class Factory, class... Args>
concept task_factory = requires(Factory& factory, Args... args) {
    {
        std::invoke(factory, std::forward<Args>(args)...)
    } -> std::same_as<task<typename std::invoke_result_t<Factory&, Args...>::value_type>>;
};

template <class Factory, class T>
struct queued_job final : queued_entry, result_state<T> {
    // Only factories with non-trivial destructors need an engagement flag
    // to release their captures before the consumer releases the result.
    static constexpr bool trivial = std::is_trivially_destructible_v<Factory>;
    [[no_unique_address]] std::conditional_t<trivial, Factory, std::optional<Factory>> factory;

    explicit queued_job(Factory&& fn, worker_context* home = nullptr)
        : result_state<T>(phase::queued, home), factory(std::move(fn)) {}

    Factory& callable() noexcept {
        if constexpr (trivial) {
            return factory;
        } else {
            return *factory;
        }
    }

    std::coroutine_handle<> finish_job() noexcept {
        if constexpr (!trivial) {
            factory.reset();
        }
        return result_state<T>::finish_job();
    }
};

// A local prebuilt task already owns a ready node in its frame.
template <class T>
struct prebuilt_job final : root_completion, result_state<T> {
    explicit prebuilt_job(worker_context& local) noexcept
        : result_state<T>(phase::queued, &local) {}
};

// A record makes a round trip. The destination owns it from request
// publication to reply publication. Only the origin deallocates it.
struct message {
    void (*process)(message*) noexcept;
    message* next = nullptr;
    std::size_t origin = 0;
};

template <class Factory, class T>
struct remote_job final : message, root_completion {
    // Only the origin publishes the result. Its outstanding counter keeps
    // that worker alive until the reply arrives, even for a dropped Future.
    using value = std::conditional_t<std::is_void_v<T>, std::monostate, T>;
    std::variant<Factory, value, std::exception_ptr> payload;
    result_state<T>* completion;

    remote_job(decltype(process) start, Factory&& fn, result_state<T>* result)
        : message{start}, payload(std::in_place_index<0>, std::move(fn)), completion(result) {}
};

std::pmr::memory_resource* job_resource() noexcept;
void respond(message& job) noexcept;
} // namespace detail

struct scheduler_options {
    std::size_t ring_capacity = 128;
    std::size_t spin_limit = 512;
    std::size_t frames_per_size = 64;
    std::vector<unsigned> cpus;
    std::vector<unsigned> numa_nodes;
    bool prefer_numa_memory = false;
    std::size_t batch_size = 8;
    bool pool_future_states = true;
    bool pool_remote_tasks = true;
    // Maximum external entries admitted per worker round and returned
    // blocks recycled per allocation or maintenance pass, respectively.
    std::size_t inbox_budget = 16;
    std::size_t future_reclaim_budget = 32;
    poller_factory make_pollers = {};
    // Fixed bytes per worker after CPU and NUMA placement. Must be a positive
    // multiple of shard_resource::page_size. Exhaustion throws std::bad_alloc.
    std::size_t memory_per_shard = 16 * 1024 * 1024;
};

struct transport_stats {
    std::size_t requests = 0;
    std::size_t responses = 0;
    std::size_t request_batches = 0;
    std::size_t response_batches = 0;
    std::size_t signals = 0;
    std::size_t notifications = 0;
    std::size_t task_upstream_allocations = 0;
    std::size_t future_allocations = 0;
    std::size_t future_upstream_allocations = 0;
    std::size_t remote_resumptions = 0;
    std::size_t resumption_batches = 0;
    std::size_t remote_frees = 0;
    std::size_t free_batches = 0;
    std::size_t inbox_admissions = 0;
    std::size_t inbox_deferrals = 0;
    std::size_t future_reclaimed = 0;
    std::size_t frames_reclaimed = 0;
    // Polling rounds that need another pass over partially collected links.
    std::size_t remote_deferrals = 0;
};

struct frame_pool_stats {
    std::size_t requests = 0;
    std::size_t hits = 0;
    std::size_t cached = 0;
};

namespace this_shard {
// Valid only on a scheduler worker. The resource must stay on its owning shard.
[[nodiscard]] std::size_t id();
[[nodiscard]] std::pmr::memory_resource* resource();
[[nodiscard]] memory::arena_stats memory_stats();
[[nodiscard]] frame_pool_stats frame_stats();
[[nodiscard]] transport_stats transport();
} // namespace this_shard

class scheduler {
public:
    explicit scheduler(std::size_t shard_count, scheduler_options options = {});
    ~scheduler();

    scheduler(const scheduler&) = delete;
    scheduler& operator=(const scheduler&) = delete;

    [[nodiscard]] std::size_t shard_count() const noexcept { return count_; }

    // Invoke the factory on the target shard and keep its captures alive across suspension.
    template <detail::task_factory Factory>
    auto submit(std::size_t shard_id, Factory factory) {
        using result_type = typename std::invoke_result_t<Factory&>::value_type;
        if (shard_id >= count_) [[unlikely]] {
            throw std::out_of_range("invalid shard id");
        }
        if (!accepting_.load(std::memory_order_acquire)) [[unlikely]] {
            throw std::runtime_error("scheduler is closed");
        }

        auto* worker = detail::dispatcher.worker;
        const bool own = worker && worker->owner == this;
        if (own && worker->id != shard_id && options_.ring_capacity) {
            using job = detail::remote_job<Factory, result_type>;
            auto completion = detail::make_state<detail::result_state<result_type>>(
                detail::phase::queued, worker);
            future<result_type> result{*completion};
            auto* request =
                std::pmr::polymorphic_allocator<>{detail::job_resource()}.new_object<job>(
                    &start_remote<Factory, result_type>, std::move(factory), completion.get());
            completion.release(); // The reply now owns the producer reference.
            send(shard_id, *request, false);
            return result;
        }

        using job = detail::queued_job<Factory, result_type>;
        auto* local = own && worker->id == shard_id ? worker : nullptr;
        auto item = detail::make_state<job>(std::move(factory), local);
        item->launch = &launch_queued<Factory, result_type>;
        item->complete = &complete_queued<job, result_type>;
        future<result_type> result{*item};
        if (local) {
            detail::dispatcher.enqueue(*item);
        } else {
            post(shard_id, *item, *item, false);
        }
        // Only transfer the producer's ownership once admission succeeds.
        item.release();
        return result;
    }

    template <class T>
    future<T> submit(std::size_t shard_id, task<T> work) {
        auto* worker = detail::dispatcher.worker;
        if (worker && worker->owner == this && worker->id == shard_id && work.handle_ &&
            !work.handle_.promise().started()) [[likely]] {
            if (!accepting_.load(std::memory_order_acquire)) [[unlikely]] {
                throw std::runtime_error("scheduler is closed");
            }
            using job = detail::prebuilt_job<T>;
            auto item = detail::make_state<job>(*worker);
            item->complete = &complete_queued<job, T>;
            auto& promise = std::exchange(work.handle_, {}).promise();
            promise.destination = static_cast<detail::root_completion*>(item.get());
            detail::dispatcher.enqueue(promise.node);
            return future<T>{*item.release()};
        }
        // Preserve remote routing and report a consumed task through its Future.
        return submit(shard_id, [work = std::move(work)]() mutable { return std::move(work); });
    }

    // External producers can reserve a whole FIFO range in one operation.
    // Each job owns its own copy of the callable, including across suspension.
    template <detail::task_factory<std::size_t&> Factory>
        requires std::copy_constructible<Factory>
    auto submit_external_batch(std::size_t shard_id, std::size_t count, Factory factory) {
        using result_type = typename std::invoke_result_t<Factory&, std::size_t&>::value_type;
        if (shard_id >= count_) {
            throw std::out_of_range("invalid shard id");
        }
        if (detail::on_worker()) {
            throw std::logic_error("submit_external_batch requires an external thread");
        }
        if (!accepting_.load(std::memory_order_acquire)) {
            throw std::runtime_error("scheduler is closed");
        }

        std::vector<future<result_type>> results;
        results.reserve(count);
        // These links stay private until post reserves the last node and
        // publishes the first. The worker still admits one node per budget unit.
        detail::ready_node* first = nullptr;
        detail::ready_node* last = nullptr;
        try {
            for (std::size_t i = 0; i < count; ++i) {
                auto fn = [factory, i]() mutable {
                    return std::invoke(factory, i);
                };
                using bound = decltype(fn);
                using job = detail::queued_job<bound, result_type>;
                auto item = detail::make_state<job>(std::move(fn));
                item->launch = &launch_queued<bound, result_type>;
                item->complete = &complete_queued<job, result_type>;
                results.push_back(future<result_type>{*item});
                if (last) {
                    std::construct_at(&last->inbound, item.get());
                } else {
                    first = item.get();
                }
                last = item.release();
            }
            if (last) {
                post(shard_id, *first, *last, false);
            }
        } catch (...) {
            // Allocation, copying or admission failed before publication.
            // Drop the job side first. The vector still owns the Future side.
            for (auto& result : results) {
                result.state_->release();
            }
            throw;
        }
        return results;
    }

    // Reject new submissions, drain accepted work and join. Call from outside this scheduler.
    void shutdown();

private:
    template <class T>
    static void launch(task<T> work, detail::root_completion& owner) {
        if (!work.handle_ || work.handle_.promise().started()) [[unlikely]] {
            detail::throw_consumed_task();
        }
        work.handle_.promise().destination = &owner;
#ifdef OKONOMIYAKI_ENABLE_COROUTINE_STACK
        detail::dispatcher.set_current(&work.handle_.promise().node);
#endif
        std::exchange(work.handle_, {}).resume();
    }

    template <class Factory, class T>
    static void launch_queued(detail::queued_entry* entry) noexcept {
        auto& item = *static_cast<detail::queued_job<Factory, T>*>(entry);
        try {
            launch(std::invoke(item.callable()), item);
            return;
        } catch (...) {
            item.store_error(std::current_exception());
        }
        item.finish_job().resume();
    }

    // Returning from here destroys the suspended frame before the caller
    // releases the factory, including when moving the result throws.
    template <class T>
    static T take_result(std::coroutine_handle<> frame) {
        task<T> work{task<T>::handle_type::from_address(frame.address())};
        return work.await_resume();
    }

    template <class Job, class T>
    static std::coroutine_handle<> complete_queued(detail::root_completion* entry,
                                                   std::coroutine_handle<> frame) noexcept {
        auto& item = *static_cast<Job*>(entry);
        try {
            if constexpr (std::is_void_v<T>) {
                take_result<T>(frame);
                item.store_value();
            } else {
                item.store_value(take_result<T>(frame));
            }
        } catch (...) {
            item.store_error(std::current_exception());
        }
        return item.finish_job();
    }

    template <class Factory, class T>
    static void finish_remote(detail::message* item) noexcept {
        auto* job = static_cast<detail::remote_job<Factory, T>*>(item);
        try {
            if (job->payload.index() == 2) {
                job->completion->store_error(std::move(std::get<2>(job->payload)));
            } else if constexpr (std::is_void_v<T>) {
                job->completion->store_value();
            } else {
                job->completion->store_value(std::move(std::get<1>(job->payload)));
            }
        } catch (...) {
            job->completion->store_error(std::current_exception());
        }
        // Responses run before the local ready quota starts. Local waiters
        // rejoin the FIFO. Escaped consumers still register via the shared state.
        if (auto* waiter = job->completion->publish_job()) {
            detail::dispatcher.enqueue(*waiter);
        }
        std::pmr::polymorphic_allocator<>{detail::job_resource()}.delete_object(job);
    }

    template <class Factory, class T>
    static void reply(detail::remote_job<Factory, T>* job) noexcept {
        job->process = &finish_remote<Factory, T>;
        detail::respond(*job);
    }

    template <class Factory, class T>
    static std::coroutine_handle<> complete_remote(detail::root_completion* entry,
                                                   std::coroutine_handle<> frame) noexcept {
        auto* job = static_cast<detail::remote_job<Factory, T>*>(entry);
        try {
            if constexpr (std::is_void_v<T>) {
                take_result<T>(frame);
                job->payload.template emplace<1>();
            } else {
                job->payload.template emplace<1>(take_result<T>(frame));
            }
        } catch (...) {
            job->payload.template emplace<2>(std::current_exception());
        }
        reply(job);
        return std::noop_coroutine();
    }

    template <class Factory, class T>
    static void start_remote(detail::message* item) noexcept {
        auto* job = static_cast<detail::remote_job<Factory, T>*>(item);
        job->complete = &complete_remote<Factory, T>;
        try {
            launch(std::invoke(std::get<0>(job->payload)), *job);
        } catch (...) {
            job->payload.template emplace<2>(std::current_exception());
            reply(job);
        }
    }

    struct shard;
    friend class detail::shard_storage;
    friend void detail::respond(detail::message&) noexcept;
    friend void detail::resume_on(detail::worker_context&, detail::ready_node&) noexcept;
    void send(std::size_t id, detail::message& message, bool response) noexcept;
    void mark_dirty(detail::worker_data& local, std::size_t id) noexcept;
    void flush(detail::worker_data& local) noexcept;
    void post(std::size_t shard_id, detail::ready_node& first, detail::ready_node& last,
              bool continuation);
    void run(std::size_t shard_id, std::latch& started);
    template <bool Polling>
    void run_loop(detail::worker_data& local) noexcept;
    void close_workers() noexcept;

    const std::size_t count_;
    const scheduler_options options_;
    std::unique_ptr<shard[]> shards_;
    std::atomic<bool> accepting_{true};
    std::latch start_gate_{1};
    bool startup_failed_ = false;
    std::latch quiescent_;
    std::once_flag shutdown_once_;
};

} // namespace okonomiyaki::runtime

#ifdef OKONOMIYAKI_RESTORE_CALLER_OPTIONS
#pragma GCC pop_options
#undef OKONOMIYAKI_RESTORE_CALLER_OPTIONS
#endif
