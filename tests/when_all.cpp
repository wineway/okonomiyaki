#include <okonomiyaki/runtime/scheduler.hpp>
#include <okonomiyaki/runtime/when_all.hpp>

#include "check.hpp"

#include <algorithm>
#include <array>
#include <chrono>
#include <memory>
#include <ranges>
#include <thread>
#include <tuple>
#include <type_traits>
#include <utility>
#include <vector>

namespace rt = okonomiyaki::runtime;

namespace {
template <class... I>
concept joinable = requires(I&&... input) { rt::when_all{std::forward<I>(input)...}; };

template <class... I>
using group_type = decltype(rt::when_all{std::declval<I>()...});

template <class... I>
using result = decltype(std::declval<group_type<I...>>().operator co_await().await_resume());

using pair_group = group_type<rt::task<int>, rt::task<int>>;
static_assert(std::is_nothrow_move_constructible_v<pair_group>);
static_assert(!std::is_copy_constructible_v<pair_group>);
static_assert(!std::is_move_assignable_v<pair_group>);
// Parentheses would leave the order of the two calls unspecified.
static_assert(!std::is_constructible_v<pair_group, rt::task<int>, rt::task<int>>);
static_assert(!joinable<int> && !joinable<rt::task<int>&> && !joinable<rt::future<int>&>);
static_assert(!joinable<std::vector<rt::task<>>&> && !joinable<std::future<int>>);
static_assert(std::is_void_v<result<>>);
static_assert(std::is_void_v<result<rt::task<>, rt::future<void>>>);
static_assert(std::is_void_v<result<std::vector<rt::task<>>>>);
static_assert(std::is_same_v<result<rt::task<int>>, std::tuple<int>>);
static_assert(std::is_same_v<result<rt::task<int>, rt::task<>, rt::future<long>>,
                             std::tuple<int, std::monostate, long>>);
static_assert(std::is_same_v<result<std::array<rt::future<int>, 2>>, std::array<int, 2>>);
static_assert(std::is_same_v<result<std::vector<rt::task<int>>>, std::vector<int>>);

rt::task<int> value(int n) {
    co_return n;
}

rt::task<> mark(int& n) {
    co_await rt::this_shard::yield();
    ++n;
}

rt::task<int> record(std::vector<int>& trace, int id) {
    trace.push_back(id);
    co_await rt::this_shard::yield();
    trace.push_back(id + 10);
    co_return id;
}

rt::task<int> hold(std::shared_ptr<int> token) {
    co_return *token;
}

rt::task<> check_local(rt::scheduler& pool) {
    std::vector<int> trace;
    auto peer = pool.submit(0, [&] { return record(trace, 1); });
    const auto states = rt::this_shard::transport().future_allocations;
    {
        auto dropped = rt::when_all{record(trace, 0)};
        (void)dropped;
    }
    auto left = record(trace, 2);
    auto right = record(trace, 3);
    const auto frames = rt::this_shard::frame_stats().requests;
    rt::when_all group{std::move(left), std::move(right)};
    CHECK(trace.empty());
    auto [a, b] = co_await std::move(group);
    CHECK(a == 2 && b == 3);
    CHECK((trace == std::vector{1, 2, 3, 11, 12, 13}));
    // The queued peer factory builds one frame. The group needs no adapter.
    CHECK(rt::this_shard::frame_stats().requests == frames + 1);
    CHECK(rt::this_shard::transport().future_allocations == states);
    CHECK(co_await std::move(peer) == 1);

    // A named operation must relinquish the child frames at the end of
    // the await expression. A reference to the group would retain token.
    auto token = std::make_shared<int>(42);
    std::weak_ptr<int> observer{token};
    auto named = rt::when_all{hold(std::move(token))};
    auto [held] = co_await std::move(named);
    CHECK(held == 42 && observer.expired());

    int count = 0;
    auto move_only = []() -> rt::task<std::unique_ptr<int>> {
        co_return std::make_unique<int>(5);
    };
    auto mixed = co_await rt::when_all{value(4), mark(count), move_only()};
    const auto& [v, ignored, ptr] = mixed;
    CHECK(count == 1 && v == 4 && *ptr == 5);
    co_await rt::when_all{mark(count), mark(count)};
    CHECK(count == 3);
    co_await rt::when_all{};
    co_await rt::when_all{std::array<rt::task<>, 0>{}};
    auto empty = co_await rt::when_all{std::vector<rt::future<int>>{}};
    CHECK(empty.empty());
}

rt::task<int> nested(int depth) {
    if (!depth) {
        co_return 1;
    }
    auto [a, b] = co_await rt::when_all{nested(depth - 1), nested(depth - 1)};
    co_return a + b;
}

struct move_only {
    int n;
    explicit move_only(int i) : n(i) {}
    move_only(move_only&&) noexcept = default;
    move_only& operator=(move_only&&) = delete;
};

rt::task<move_only> make_move_only(int i) {
    co_return i;
}

rt::task<> check_collections() {
    // A group larger than the local dispatch budget spans several rounds.
    CHECK(co_await nested(8) == 256);
    auto input = std::array{make_move_only(12), make_move_only(34)};
    auto array = co_await rt::when_all{std::move(input)};
    CHECK(array[0].n == 12 && array[1].n == 34);

    auto* resource = rt::this_shard::resource();
    std::pmr::vector<rt::task<int>> tasks{resource};
    for (int i = 0; i < 257; ++i) {
        tasks.push_back(value(i));
    }
    auto output = co_await rt::when_all{std::move(tasks)};
    CHECK(output.get_allocator().resource() == resource);
    CHECK(output.size() == 257);
    for (int i = 0; i < 257; ++i) {
        CHECK(output[static_cast<std::size_t>(i)] == i);
    }

    int calls = 0;
    std::vector<rt::task<>> actions;
    for (int i = 0; i < 129; ++i) {
        actions.push_back(mark(calls));
    }
    co_await rt::when_all{std::move(actions)};
    CHECK(calls == 129);
    auto from_view = co_await rt::when_all{std::views::iota(7, 10) | std::views::transform(value)};
    CHECK((from_view == std::vector{7, 8, 9}));
}

rt::task<> check_unordered_pool() {
    // Independently allocated inputs may still be rearranged before the join.
    auto a = value(1);
    auto b = value(2);
    auto c = value(3);
    auto [x, y, z] = co_await rt::when_all{std::move(b), std::move(c), std::move(a)};
    CHECK(x == 2 && y == 3 && z == 1);

    std::array input{value(1), value(2), value(3)};
    std::swap(input.front(), input.back());
    auto output = co_await rt::when_all{std::move(input)};
    CHECK((output == std::array{3, 2, 1}));

    std::vector<rt::task<int>> many;
    for (int i = 0; i != 64; ++i) {
        many.push_back(value(i));
    }
    std::rotate(many.begin(), many.begin() + 17, many.end());
    auto results = co_await rt::when_all{std::move(many)};
    for (int i = 0; i != 64; ++i) {
        CHECK(results[static_cast<std::size_t>(i)] == (i + 17) % 64);
    }
}

// A parameter lives in the frame until it is destroyed, past final_suspend.
struct lifetime {
    std::vector<int>& trace;
    int id;

    lifetime(std::vector<int>& log, int value) : trace(log), id(value) { trace.push_back(id); }
    lifetime(lifetime&& other) noexcept : trace(other.trace), id(std::exchange(other.id, 0)) {}
    ~lifetime() {
        if (id) {
            trace.push_back(-id);
        }
    }
};

rt::task<int> tracked(lifetime item, int turns) {
    for (int i = 0; i < turns; ++i) {
        co_await rt::this_shard::yield();
    }
    item.trace.push_back(10 + item.id);
    co_return item.id;
}

rt::task<> check_group_order() {
    std::vector<int> trace;
    trace.reserve(9);
    auto make = [&](int id, int turns = 0) {
        return tracked({trace, id}, turns);
    };
    rt::promise<int> ready;
    ready.set_value(42);
    rt::when_all group{make(1, 2), ready.get_future(), make(2), make(3, 1)};
    CHECK((trace == std::vector{1, 2, 3}));
    auto [a, future, b, c] = co_await std::move(group);
    CHECK(a == 1 && future == 42 && b == 2 && c == 3);
    CHECK((trace == std::vector{1, 2, 3, 12, 13, 11, -3, -2, -1}));

    trace.clear();
    {
        rt::when_all original{make(1), make(2), make(3)};
        rt::when_all dropped{std::move(original)};
        CHECK((trace == std::vector{1, 2, 3}));
        (void)dropped;
    }
    CHECK((trace == std::vector{1, 2, 3, -3, -2, -1}));

    trace.clear();
    {
        rt::when_all dropped{std::array{make(1), make(2), make(3)}};
        (void)dropped;
    }
    CHECK((trace == std::vector{1, 2, 3, -3, -2, -1}));

    trace.clear();
    expect_throw<std::domain_error>([&] {
        auto fail = []() -> rt::task<int> {
            throw std::domain_error("initializer");
        };
        (void)rt::when_all{make(1), make(2), fail()};
    });
    CHECK((trace == std::vector{1, 2, -2, -1}));

    trace.clear();
    expect_throw<std::domain_error>([&] {
        auto range = std::views::iota(1, 8) | std::views::transform([&](int i) {
                         if (i == 4) {
                             throw std::domain_error("range");
                         }
                         return make(i);
                     });
        (void)rt::when_all{std::move(range)};
    });
    CHECK((trace == std::vector{1, 2, 3, -3, -2, -1}));
}

rt::task<int> delayed_failure() {
    co_await rt::this_shard::yield();
    throw std::domain_error("first in input order");
}

rt::task<> failure() {
    throw std::range_error("first to finish");
    co_return;
}

struct throwing_move {
    explicit throwing_move(int) {}
    throwing_move(throwing_move&&) { throw std::overflow_error("extract"); }
};

rt::task<> check_errors() {
    int finished = 0;
    try {
        co_await rt::when_all{delayed_failure(), failure(), mark(finished)};
        CHECK(false);
    } catch (const std::domain_error&) {
        CHECK(finished == 1);
    }
    auto bad_value = []() -> rt::task<throwing_move> {
        co_return 1;
    };
    try {
        co_await rt::when_all{bad_value(), mark(finished)};
        CHECK(false);
    } catch (const std::overflow_error&) {
        CHECK(finished == 2);
    }
    // Failure to stage a consumed child cannot leave earlier nodes on ready.
    auto used = value(7);
    CHECK(co_await std::move(used) == 7);
    try {
        co_await rt::when_all{mark(finished), std::move(used)};
        CHECK(false);
    } catch (const std::logic_error&) {
    }
    co_await rt::this_shard::yield();
    CHECK(finished == 2);

    try {
        co_await rt::when_all{rt::future<int>{}, mark(finished)};
        CHECK(false);
    } catch (const std::future_error& error) {
        CHECK(error.code() == std::future_errc::no_state && finished == 3);
    }
    rt::future<void> broken;
    {
        rt::promise<void> p;
        broken = p.get_future();
    }
    try {
        co_await rt::when_all{std::move(broken), mark(finished)};
        CHECK(false);
    } catch (const std::future_error& error) {
        CHECK(error.code() == std::future_errc::broken_promise && finished == 4);
    }
}

rt::task<> signal(rt::promise<int> p) {
    p.set_value(42);
    co_await rt::this_shard::yield();
}

rt::task<> check_futures(rt::scheduler& pool) {
    // Already completed inputs must not give another ready job a turn.
    std::vector<int> trace;
    auto local_job = pool.submit(0, [] { return value(17); });
    auto peer = pool.submit(0, [&trace] { return record(trace, 7); });
    rt::promise<int> ready;
    rt::promise<void> done;
    ready.set_value(42);
    done.set_value();
    auto [immediate, ignored] = co_await rt::when_all{ready.get_future(), done.get_future()};
    CHECK(immediate == 42 && trace.empty());
    // The group gets one FIFO turn after both queued producers. It must
    // resume before peer runs for the second time.
    auto [only] = co_await rt::when_all{std::move(local_job)};
    CHECK(only == 17 && trace == std::vector{7});
    CHECK(co_await std::move(peer) == 7);

    // The first Future needs a later lazy input to run. Registering a wait
    // must not serialize startup or let a fast Future resume the parent early.
    rt::promise<int> p;
    auto f = p.get_future();
    auto [answer, sent, local, remote] = co_await rt::when_all{
        std::move(f), signal(std::move(p)), pool.submit(0, [] { return value(11); }),
        pool.submit(1, [] { return value(23); })};
    CHECK(answer == 42 && local == 11 && remote == 23);
    CHECK(rt::this_shard::id() == 0);

    for (int pass = 0; pass < 32; ++pass) {
        std::array<rt::future<int>, 65> inputs;
        for (std::size_t i = 0; i < inputs.size(); ++i) {
            inputs[i] = pool.submit(i % 2, [i] { return value(static_cast<int>(i)); });
        }
        const auto frames = rt::this_shard::frame_stats().requests;
        const auto states = rt::this_shard::transport().future_allocations;
        auto values = co_await rt::when_all{std::move(inputs)};
        CHECK(rt::this_shard::id() == 0);
        // Only the even-indexed factories create frames on this shard.
        CHECK(rt::this_shard::frame_stats().requests == frames + (inputs.size() + 1) / 2);
        CHECK(rt::this_shard::transport().future_allocations == states);
        for (std::size_t i = 0; i < values.size(); ++i) {
            CHECK(values[i] == static_cast<int>(i));
        }
    }

    int finished = 0;
    try {
        co_await rt::when_all{pool.submit(1, delayed_failure), pool.submit(0, failure),
                              pool.submit(0, [&finished] { return mark(finished); })};
        CHECK(false);
    } catch (const std::domain_error&) {
        CHECK(finished == 1);
    }
    std::vector<rt::future<void>> actions;
    for (int i = 0; i < 32; ++i) {
        actions.push_back(pool.submit(0, [&finished] { return mark(finished); }));
    }
    co_await rt::when_all{std::move(actions)};
    CHECK(finished == 33);
}

rt::task<> noop() {
    co_return;
}

void check_peer_wakeup(rt::scheduler& pool, bool spsc) {
    rt::promise<int> first, last;
    auto group =
        pool.submit(0, [a = first.get_future(), b = last.get_future()]() mutable -> rt::task<int> {
            auto [x, y] = co_await rt::when_all{std::move(a), std::move(b)};
            CHECK(rt::this_shard::id() == 0);
            co_return x + y;
        });
    // A FIFO barrier ensures that the group has subscribed on shard 0.
    // Completing a manual promise on shard 1 bypasses the request/reply path.
    pool.submit(0, noop).get();
    auto wake = pool.submit(1, [&first]() -> rt::task<bool> {
        const auto before = rt::this_shard::transport().remote_resumptions;
        first.set_value(12);
        co_return rt::this_shard::transport().remote_resumptions == before + 1;
    });
    CHECK(wake.get() == spsc);
    CHECK(!group.is_ready());
    last.set_value(30);
    CHECK(group.get() == 42);
}

void check_external() {
    rt::scheduler_options options;
    options.spin_limit = 0;
    options.inbox_budget = 1;
    rt::scheduler pool{1, options};
    for (int i = 0; i < 256; ++i) {
        rt::promise<int> a, b;
        rt::promise<void> c;
        auto done = pool.submit(0,
                                [f = a.get_future(), g = b.get_future(),
                                 h = c.get_future()]() mutable -> rt::task<int> {
                                    auto [x, y, ignored] = co_await rt::when_all{
                                        std::move(f), std::move(g), std::move(h)};
                                    CHECK(rt::this_shard::id() == 0);
                                    co_return x + y;
                                });
        if (i % 2 == 0) {
            pool.submit(0, noop).get();
        }
        a.set_value(12);
        b.set_value(30);
        c.set_value();
        CHECK(done.get() == 42);
    }
}

void check_shutdown() {
    rt::scheduler_options options;
    options.spin_limit = 0;
    rt::scheduler pool{1, options};
    rt::promise<int> first, last;
    auto a = first.get_future();
    CHECK(a.wait_for(std::chrono::milliseconds(1)) == std::future_status::timeout);
    auto group =
        pool.submit(0, [a = std::move(a), b = last.get_future()]() mutable -> rt::task<int> {
            auto [x, y, z] = co_await rt::when_all{std::move(a), value(10), std::move(b)};
            co_return x + y + z;
        });
    pool.submit(0, noop).get();
    first.set_value(12);
    pool.submit(0, noop).get(); // The same inbox node is now waiting on last.
    CHECK(!group.is_ready());
    std::jthread close([&] { pool.shutdown(); });
    for (;;) {
        try {
            pool.submit(0, noop).get();
        } catch (const std::runtime_error&) {
            break;
        }
    }
    last.set_value(20);
    close.join();
    CHECK(group.get() == 42);
}
} // namespace

int main() {
    rt::scheduler pool{1};
    pool.submit(0, [&] { return check_local(pool); }).get();
    pool.submit(0, check_collections).get();
    pool.submit(0, check_errors).get();
    constexpr auto stacked = rt::frame_stack_mode::enabled;
    pool.submit<stacked>(0, [&] { return check_local(pool); }).get();
    pool.submit<stacked>(0, check_collections).get();
    pool.submit<rt::frame_stack_mode::disabled>(0, check_unordered_pool).get();
    pool.submit<stacked>(0, check_group_order).get();
    pool.submit<stacked>(0, check_errors).get();
    for (std::size_t capacity : {0U, 1U, 128U}) {
        rt::scheduler_options options;
        options.ring_capacity = capacity;
        options.spin_limit = 0;
        rt::scheduler shards{2, options};
        shards.submit(0, [&] { return check_futures(shards); }).get();
        shards.submit<stacked>(0, [&] { return check_futures(shards); }).get();
        check_peer_wakeup(shards, capacity != 0);
    }
    check_external();
    check_shutdown();
}
