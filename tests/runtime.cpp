#include <okonomiyaki/runtime/scheduler.hpp>

#include "check.hpp"

#include <cstdint>
#include <limits>
#include <thread>
#include <utility>
#include <vector>

namespace rt = okonomiyaki::runtime;

static_assert(std::movable<rt::task<int>> && !std::copyable<rt::task<int>>);

rt::task<int> increment(int value) {
    co_await rt::this_shard::yield();
    co_return value + 1;
}

rt::task<void> fail() {
    co_await rt::this_shard::yield();
    throw std::domain_error("failure in child");
}

template <class Work>
concept submittable =
    requires(rt::scheduler& pool, Work&& work) { pool.submit(0, std::forward<Work>(work)); };

static_assert(submittable<decltype(fail)>);
static_assert(!submittable<rt::task<>> && !submittable<rt::task<int>>);
static_assert(!submittable<rt::task<int>&>);

rt::task<void> hold(std::shared_ptr<int> value) {
    ++*value;
    co_return;
}

void check_ownership() {
    auto value = std::make_shared<int>(0);
    {
        auto work = hold(value);
        auto replacement = hold(value);
        replacement = std::move(work);
        CHECK(value.use_count() == 2);
        CHECK(*value == 0);
    }
    CHECK(value.use_count() == 1);
    CHECK(*value == 0);

    rt::scheduler scheduler{1};
    // A factory that hands back a consumed task reports an error via the Future.
    auto once = [work = increment(41)]() mutable {
        return std::move(work);
    };
    auto first = scheduler.submit(0, std::move(once));
    auto second = scheduler.submit(0, std::move(once));
    CHECK(first.get() == 42);
    expect_throw<std::logic_error>([&] { (void)second.get(); });
}

rt::task<std::uintptr_t> inspect(std::size_t expected) {
    auto* resource = rt::this_shard::resource();
    const auto thread = std::this_thread::get_id();
    std::pmr::vector<int> values{resource};
    values.push_back(41);
    auto child = increment(values.front());
    const auto result = co_await std::move(child);
    CHECK(result == 42);
    CHECK(rt::this_shard::id() == expected);
    CHECK(rt::this_shard::resource() == resource);
    CHECK(std::this_thread::get_id() == thread);
    CHECK(values.front() == 41);
    co_return reinterpret_cast<std::uintptr_t>(resource);
}

void check_tasks() {
    rt::scheduler scheduler{2};
    CHECK(scheduler.shard_count() == 2);
    const auto first = scheduler.submit(0, [] { return inspect(0); }).get();
    CHECK(first == scheduler.submit(0, [] { return inspect(0); }).get());
    CHECK(first != scheduler.submit(1, [] { return inspect(1); }).get());

    auto moved = scheduler.submit(
        1, [data = std::make_unique<int>(7)]() mutable -> rt::task<std::unique_ptr<int>> {
            co_await rt::this_shard::yield();
            ++*data;
            co_return std::move(data);
        });
    CHECK(*moved.get() == 8);

    auto failure = scheduler.submit(0, []() -> rt::task<void> { co_await fail(); });
    expect_throw<std::domain_error>([&] { failure.get(); });
    auto factory_failure = scheduler.submit(
        0, []() -> rt::task<int> { throw std::invalid_argument("failed before creating task"); });
    expect_throw<std::invalid_argument>([&] { (void)factory_failure.get(); });
    CHECK(scheduler.submit(0, [] { return increment(1); }).get() == 2);
}

void check_local_fifo() {
    rt::scheduler scheduler{1};
    std::vector<int> trace;
    auto parent = scheduler.submit(0, [&]() -> rt::task<void> {
        trace.push_back(1);
        scheduler.submit(0, [&trace]() -> rt::task<void> {
            trace.push_back(2);
            co_await rt::this_shard::yield();
            trace.push_back(4);
        });
        co_await rt::this_shard::yield();
        trace.push_back(3);
        co_await rt::this_shard::yield();
        trace.push_back(5);
    });
    parent.get();
    CHECK((trace == std::vector{1, 2, 3, 4, 5}));
}

void check_lifecycle() {
    expect_throw<std::invalid_argument>([] { rt::scheduler invalid{0}; });
    expect_throw<std::invalid_argument>(
        [] { rt::scheduler invalid{std::numeric_limits<std::size_t>::max()}; });
    expect_throw<std::logic_error>([] { (void)rt::this_shard::id(); });
    expect_throw<std::logic_error>([] { (void)rt::this_shard::resource(); });

    rt::scheduler scheduler{1};
    expect_throw<std::out_of_range>([&] { scheduler.submit(1, [] { return increment(1); }); });
    scheduler
        .submit(0,
                [&]() -> rt::task<void> {
                    expect_throw<std::logic_error>([&] { scheduler.shutdown(); });
                    co_return;
                })
        .get();
    auto pending = scheduler.submit(0, [] { return increment(41); });
    scheduler.shutdown();
    scheduler.shutdown();
    CHECK(pending.get() == 42);
    expect_throw<std::runtime_error>([&] { scheduler.submit(0, [] { return increment(0); }); });
}

int main() {
    check_ownership();
    check_tasks();
    check_local_fifo();
    check_lifecycle();
}
