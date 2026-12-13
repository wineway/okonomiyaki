#include <okonomiyaki/runtime/scheduler.hpp>

#include "check.hpp"

#include <atomic>
#include <barrier>
#include <chrono>
#include <latch>
#include <memory>
#include <thread>
#include <vector>

using namespace std::chrono_literals;
namespace rt = okonomiyaki::runtime;

static_assert(std::movable<rt::future<int>> && !std::copyable<rt::future<int>>);
static_assert(std::movable<rt::promise<int>> && !std::copyable<rt::promise<int>>);

void check_values() {
    rt::promise<std::unique_ptr<int>> promise;
    promise.set_value(std::make_unique<int>(42));
    auto result = promise.get_future();
    expect_throw<std::future_error>([&] { (void)promise.get_future(); });
    CHECK(result.is_ready());
    CHECK(*result.get() == 42);
    CHECK(!result.valid());
    expect_throw<std::future_error>([&] { (void)result.get(); });
    expect_throw<std::future_error>([&] { promise.set_value(nullptr); });

    rt::promise<void> completion;
    auto done = completion.get_future();
    CHECK(done.wait_for(0s) == std::future_status::timeout);
    CHECK(done.wait_until(std::chrono::steady_clock::now() + 1ms) == std::future_status::timeout);
    std::jthread producer{[&] { completion.set_value(); }};
    CHECK(done.wait_for(1s) == std::future_status::ready);
    done.wait();
    done.get();

    rt::future<int> abandoned;
    {
        rt::promise<int> source;
        abandoned = source.get_future();
    }
    try {
        (void)abandoned.get();
        CHECK(false);
    } catch (const std::future_error& error) {
        CHECK(error.code() == std::future_errc::broken_promise);
    }

    rt::promise<int> moved;
    auto lost = moved.get_future();
    moved = rt::promise<int>{};
    expect_throw<std::future_error>([&] { (void)lost.get(); });
    auto failure = moved.get_future();
    moved.set_exception(std::make_exception_ptr(std::domain_error("failed")));
    expect_throw<std::domain_error>([&] { (void)failure.get(); });
}

void check_bridge() {
    rt::promise<int> promise;
    std::future<int> result = promise.get_future();
    promise.set_value(19);
    CHECK(result.get() == 19);

    rt::promise<void> error;
    error.set_exception(std::make_exception_ptr(std::runtime_error("test")));
    std::future<void> failure = error.get_future();
    expect_throw<std::runtime_error>([&] { failure.get(); });

    rt::promise<int> source;
    auto shared = source.get_future().share();
    source.set_value(42);
    CHECK(shared.get() == 42);
    CHECK(shared.get() == 42);

    std::future<void> broken;
    {
        rt::promise<void> producer;
        broken = producer.get_future();
    }
    expect_throw<std::future_error>([&] { broken.get(); });

    struct throwing_move {
        explicit throwing_move(int) {}
        throwing_move(throwing_move&&) { throw std::domain_error("bridge move"); }
    };
    for (bool ready : {false, true}) {
        rt::promise<throwing_move> producer;
        if (ready) {
            producer.set_value(1);
        }
        std::future<throwing_move> converted = producer.get_future();
        if (!ready) {
            producer.set_value(1);
        }
        expect_throw<std::domain_error>([&] { (void)converted.get(); });
    }

    // An exception pointer can be the successful value, too.
    auto error_value = std::make_exception_ptr(std::domain_error("value"));
    rt::promise<std::exception_ptr> pointer;
    std::future<std::exception_ptr> as_value = pointer.get_future();
    pointer.set_value(error_value);
    CHECK(as_value.get() == error_value);
}

void check_await() {
    rt::scheduler scheduler{2};
    auto result = scheduler.submit(0, [&]() -> rt::task<int> {
        const auto home = std::this_thread::get_id();
        auto local = scheduler.submit(0, []() -> rt::task<int> { co_return 10; });
        expect_throw<std::logic_error>([&] { (void)local.get(); });
        const int value = co_await std::move(local);
        auto remote = scheduler.submit(1, [&]() -> rt::task<int> {
            CHECK(rt::this_shard::id() == 1);
            const int nested = co_await scheduler.submit(0, []() -> rt::task<int> {
                CHECK(rt::this_shard::id() == 0);
                co_return 32;
            });
            CHECK(rt::this_shard::id() == 1);
            co_return nested;
        });
        const int answer = co_await std::move(remote);
        CHECK(home == std::this_thread::get_id());
        try {
            co_await scheduler.submit(1, []() -> rt::task<void> {
                co_await rt::this_shard::yield();
                throw std::range_error("remote error");
            });
            CHECK(false);
        } catch (const std::range_error&) {
            CHECK(home == std::this_thread::get_id());
        }
        co_return value + answer;
    });
    CHECK(result.get() == 42);
}

void check_drain() {
    rt::scheduler_options options;
    options.spin_limit = 0;
    rt::scheduler scheduler{1, options};
    rt::promise<int> external;
    auto result = scheduler.submit(0, [&]() -> rt::task<int> {
        const auto value = co_await external.get_future();
        CHECK(rt::this_shard::id() == 0);
        co_return value;
    });
    auto noop = []() -> rt::task<void> {
        co_return;
    };
    scheduler.submit(0, noop).get();
    std::jthread stop{[&] { scheduler.shutdown(); }};
    for (;;) {
        try {
            scheduler.submit(0, noop).get();
        } catch (const std::runtime_error&) {
            break;
        }
    }
    external.set_value(9);
    CHECK(result.get() == 9);
}

void check_concurrent_release() {
    struct tracked {
        std::atomic<unsigned>& destroyed;
        explicit tracked(std::atomic<unsigned>& count) : destroyed(count) {}
        ~tracked() { ++destroyed; }
    };
    using result = std::unique_ptr<tracked>;
    constexpr std::size_t count = 2048;
    std::atomic<unsigned> destroyed{};
    std::vector<rt::promise<result>> sources(count);
    std::vector<rt::future<result>> values;
    for (auto& source : sources) {
        values.push_back(source.get_future());
    }
    std::barrier sync{2};
    std::jthread producer{[&] {
        for (std::size_t i = 0; i < count; ++i) {
            auto source = std::move(sources[i]);
            auto value = std::make_unique<tracked>(destroyed);
            sync.arrive_and_wait();
            source.set_value(std::move(value));
        }
    }};
    for (std::size_t i = 0; i < count; ++i) {
        auto value = std::move(values[i]);
        sync.arrive_and_wait();
        // Race completion and release on both sides, with and without a waiter.
        if (i % 4 == 0) {
            CHECK(value.get() != nullptr);
        } else if (i % 4 == 1) {
            std::future<result> converted = std::move(value);
            CHECK(converted.get() != nullptr);
        } else if (i % 4 == 2) {
            std::future<result> discarded = std::move(value);
        }
    }
    producer.join();
    CHECK(destroyed.load() == count);
}

// Force each order of completion, timed registration and consumer release.
void check_queued_delivery() {
    rt::scheduler scheduler{1};
    std::latch entered{1}, go{1};
    auto gate = scheduler.submit(0, [&]() -> rt::task<> {
        entered.count_down();
        go.wait();
        co_return;
    });
    entered.wait();
    auto value = []() -> rt::task<int> {
        co_return 42;
    };
    auto timed = scheduler.submit(0, value);
    auto timed_bridge = scheduler.submit(0, value);
    auto discarded = scheduler.submit(0, value);
    auto delivered = scheduler.submit(0, value);
    auto forwarded = scheduler.submit(0, value).share();
    auto failure =
        scheduler.submit(0, []() -> rt::task<int> { throw std::domain_error("queued failure"); });
    CHECK(timed.wait_for(1ms) == std::future_status::timeout);
    CHECK(timed_bridge.wait_for(1ms) == std::future_status::timeout);
    std::future<int> converted = std::move(timed_bridge);
    CHECK(discarded.wait_for(1ms) == std::future_status::timeout);
    discarded = {};
    auto counted = std::make_shared<int>();
    auto abandoned = scheduler.submit(0, [counted]() -> rt::task<std::shared_ptr<int>> {
        ++*counted;
        co_return counted;
    });
    abandoned = {};
    go.count_down();
    gate.get();
    scheduler.shutdown();
    CHECK(*counted == 1 && counted.use_count() == 1);
    CHECK(timed.get() == 42 && forwarded.get() == 42);
    CHECK(converted.get() == 42);
    CHECK(delivered.is_ready() && delivered.wait_for(0ns) == std::future_status::ready);
    CHECK(delivered.share().get() == 42);
    expect_throw<std::domain_error>([&] { (void)failure.get(); });
}

// Publish a move-only result at the same time as the consumer drops its
// Future, blocks, or switches to a std::future. Check exactly one destruction.
void check_delivery_races() {
    struct tracked {
        std::atomic<unsigned>& count;
        explicit tracked(std::atomic<unsigned>& n) : count(n) {}
        ~tracked() { ++count; }
    };
    using value = std::unique_ptr<tracked>;
    constexpr unsigned jobs = 2048;
    std::atomic<unsigned> destroyed{0};
    std::barrier start{2};
    rt::scheduler scheduler{1};
    for (unsigned i = 0; i < jobs; ++i) {
        auto result = scheduler.submit(0, [&]() -> rt::task<value> {
            auto p = std::make_unique<tracked>(destroyed);
            start.arrive_and_wait();
            co_return p;
        });
        start.arrive_and_wait();
        switch (i % 4) {
        case 0:
            break; // Discard immediately.
        case 1:
            CHECK(result.get());
            break;
        case 2: {
            std::future<value> standard = std::move(result);
            CHECK(standard.get());
            break;
        }
        case 3:
            (void)result.wait_for(1ns);
            CHECK(result.get());
            break;
        }
    }
    scheduler.shutdown();
    CHECK(destroyed.load() == jobs);
}

int main() {
    check_queued_delivery();
    check_delivery_races();
    check_concurrent_release();
    check_values();
    check_bridge();
    check_await();
    check_drain();
}
