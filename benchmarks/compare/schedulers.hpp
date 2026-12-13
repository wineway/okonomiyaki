#pragma once

#include "harness.hpp"

#include <okonomiyaki/runtime/scheduler.hpp>

#include <boost/asio/co_spawn.hpp>
#include <boost/asio/deferred.hpp>
#include <boost/asio/executor_work_guard.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/post.hpp>
#include <boost/asio/use_future.hpp>
#include <concurrencpp/concurrencpp.h>
#include <coro/thread_pool.hpp>

#include <array>
#include <functional>
#include <future>
#include <thread>

namespace bench {

namespace rt = okonomiyaki::runtime;
namespace asio = boost::asio;
namespace cc = concurrencpp;

class okonomiyaki_backend {
    rt::scheduler scheduler{workers};

public:
    auto submit(std::size_t shard, job work) {
        return scheduler.submit(shard, [work]() -> rt::task<std::size_t> {
            work.start();
            for (std::size_t i = 0; i < work.yields; ++i) {
                co_await rt::this_shard::yield();
            }
            co_return work.id;
        });
    }
};

class asio_backend {
    struct lane {
        asio::io_context context{1};
        asio::executor_work_guard<asio::io_context::executor_type> guard{context.get_executor()};
        std::jthread thread{[this] { context.run(); }};
        ~lane() { guard.reset(); }
    };
    std::array<lane, workers> lanes;

    static asio::awaitable<std::size_t, asio::io_context::executor_type> run(job work) {
        work.start();
        for (std::size_t i = 0; i < work.yields; ++i) {
            co_await asio::post(asio::deferred);
        }
        co_return work.id;
    }

public:
    auto submit(std::size_t shard, job work) {
        return asio::co_spawn(lanes[shard].context, run(work), asio::use_future);
    }
};

class libcoro_backend {
    std::array<std::unique_ptr<coro::thread_pool>, workers> lanes;

    // Bridge the detached task to the same blocking result interface as submit/get.
    static coro::task<void> run(coro::thread_pool& pool, job work, std::promise<std::size_t> done) {
        try {
            work.start();
            for (std::size_t i = 0; i < work.yields; ++i) {
                co_await pool.yield();
            }
            done.set_value(work.id);
        } catch (...) {
            done.set_exception(std::current_exception());
        }
    }

public:
    libcoro_backend() {
        for (auto& lane : lanes) {
            lane = coro::thread_pool::make_unique({.thread_count = 1});
        }
    }

    auto submit(std::size_t shard, job work) {
        std::promise<std::size_t> done;
        auto result = done.get_future();
        auto& pool = *lanes[shard];
        if (!pool.spawn_detached(run(pool, work, std::move(done)))) {
            throw std::runtime_error("libcoro rejected task");
        }
        return result;
    }
};

template <bool use_future = false>
class concurrencpp_backend {
    std::array<cc::worker_thread_executor, workers> lanes;

    static cc::result<std::size_t> run(cc::executor_tag, cc::worker_thread_executor& lane,
                                       job work) {
        work.start();
        for (std::size_t i = 0; i < work.yields; ++i) {
            co_await cc::resume_on(lane);
        }
        co_return work.id;
    }

    // Control run: keep the same worker and scheduling calls, change result delivery.
    static cc::null_result run(cc::executor_tag, cc::worker_thread_executor& lane, job work,
                               std::promise<std::size_t> done) {
        try {
            work.start();
            for (std::size_t i = 0; i < work.yields; ++i) {
                co_await cc::resume_on(lane);
            }
            done.set_value(work.id);
        } catch (...) {
            done.set_exception(std::current_exception());
        }
    }

public:
    ~concurrencpp_backend() {
        for (auto& lane : lanes) {
            lane.shutdown();
        }
    }

    auto submit(std::size_t shard, job work) {
        if constexpr (use_future) {
            std::promise<std::size_t> done;
            auto result = done.get_future();
            run(cc::executor_tag{}, lanes[shard], work, std::move(done));
            return result;
        } else {
            return run(cc::executor_tag{}, lanes[shard], work);
        }
    }
};
} // namespace bench
