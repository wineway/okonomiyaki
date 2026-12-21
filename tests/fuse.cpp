#include <okonomiyaki/runtime/fuse.hpp>
#include <okonomiyaki/runtime/scheduler.hpp>

#include "check.hpp"

#include <concepts>
#include <future>
#include <latch>
#include <memory>
#include <optional>
#include <stdexcept>
#include <thread>
#include <type_traits>
#include <utility>

namespace rt = okonomiyaki::runtime;

namespace {
template <class Start>
concept can_fuse = requires(Start start) { rt::fuse(std::move(start)); };

template <class Step>
concept can_append =
    requires(Step step) { rt::fuse([] { return rt::future<int>{}; }).then(std::move(step)); };

template <class T>
concept can_await = requires(rt::task<>::promise_type& promise, T&& op) {
    promise.await_transform(std::forward<T>(op));
};

static_assert(can_fuse<rt::future<int> (*)()>);
static_assert(!can_fuse<rt::task<int> (*)()> && !can_fuse<rt::future<int>>);
static_assert(!can_fuse<std::future<int> (*)()> && !can_fuse<rt::future<int>& (*)()>);
static_assert(can_append<void (*)(int)> && !can_append<int (*)()>);
static_assert(!can_append<rt::task<int> (*)(int)> && !can_append<rt::future<int> (*)(int)>);
static_assert(!can_append<const int& (*)(int)>);
static_assert(!can_await<std::suspend_always>);

struct trial {
    rt::promise<int> gate;
    std::latch started{1};
    std::size_t before = 0;
    std::size_t states = 0;
    std::size_t expected_stack_frames = 0;
    int phase = 0;
    int passes = 0;
#ifdef OKONOMIYAKI_ENABLE_COROUTINE_STACK
    rt::detail::ready_node* root = nullptr;
#endif
};

thread_local trial* current;

void check_frame(int step) {
    CHECK(current->phase++ == step);
    if (step == 0) {
        auto stats = rt::this_shard::frame_stats();
        CHECK(stats.requests == current->before + 1);
        CHECK(stats.stack_frames == current->expected_stack_frames);
        CHECK(rt::this_shard::transport().future_allocations == current->states);
    }
#ifdef OKONOMIYAKI_ENABLE_COROUTINE_STACK
    auto* node = rt::detail::dispatcher.stack->current;
    CHECK(node && !node->parent);
    if (step == 0) {
        current->root = node;
    }
    CHECK(current->root == node);
#endif
}

rt::future<int> io() {
    check_frame(0);
    auto result = current->gate.get_future();
    current->started.count_down();
    return result;
}

int g(int x) {
    check_frame(1);
    return 3 * x + 1;
}

int f(int x) {
    check_frame(2);
    return x + 8;
}

auto fn2() {
    return rt::fuse<io>().then<g>();
}

using operation = decltype(fn2());
static_assert(std::same_as<operation::value_type, int>);
static_assert(std::same_as<decltype(fn2().as_task()), rt::task<int>>);
static_assert(can_await<operation> && !can_await<operation&>);
static_assert(!std::is_copy_constructible_v<operation>);
static_assert(!can_append<operation (*)(int)>);
static_assert(!rt::detail::task_factory<decltype(&fn2)>);

rt::task<int> fn1() {
    auto b = co_await fn2();
    co_return f(b);
}

rt::task<int> chained() {
    return fn2().then<f>().as_task();
}

int pass(int x) {
    CHECK(current->phase == 2 && current->passes < 6);
    ++current->passes;
    return x;
}

rt::task<int> deep() {
    auto op = fn2().then<pass>().then<pass>().then<pass>().then<pass>().then<pass>().then<pass>();
    co_return co_await std::move(op).then<f>();
}

rt::task<std::size_t> waiting() {
    co_return rt::detail::dispatcher.suspended;
}

template <rt::frame_stack_mode Mode>
void check_chain(rt::scheduler& pool, bool ready, rt::task<int> (*make)()) {
    trial state;
    if (ready) {
        state.gate.set_value(11);
    }
    auto result = pool.submit<Mode>(0, [&] {
        current = &state;
        auto stats = rt::this_shard::frame_stats();
        state.before = stats.requests;
        state.expected_stack_frames = stats.stack_frames + (Mode == rt::frame_stack_mode::enabled);
        state.states = rt::this_shard::transport().future_allocations;
        auto work = make();
        CHECK(state.phase == 0);
        return work;
    });
    if (!ready) {
        state.started.wait();
        CHECK(pool.submit(0, waiting).get() == 1);
        CHECK(!result.is_ready() && state.phase == 1);
        state.gate.set_value(11);
    }
    CHECK(result.get() == 42);
    CHECK(state.phase == 3);
    CHECK(state.passes == (make == deep ? 6 : 0));
    CHECK(pool.submit(0, waiting).get() == 0);
}

auto captured(rt::future<void> gate, int& target) {
    return rt::fuse([gate = std::move(gate)]() mutable { return std::move(gate); })
        .then([p = std::make_unique<int>(42)]() mutable { return std::move(p); })
        .then([&target](std::unique_ptr<int> p) { target = *p; })
        .then([&target] { return target; });
}

void check_captures(rt::scheduler& pool) {
    for (bool root : {true, false}) {
        int target = 0;
        rt::promise<void> gate;
        auto result =
            root ? pool.submit(0, [&] { return captured(gate.get_future(), target).as_task(); })
                 : pool.submit(0, [&]() -> rt::task<int> {
                       auto op = captured(gate.get_future(), target);
                       co_return co_await std::move(op);
                   });
        CHECK(pool.submit(0, waiting).get() == 1);
        CHECK(target == 0);
        gate.set_value();
        CHECK(result.get() == 42 && target == 42);
    }

    rt::promise<int> gate;
    gate.set_value(42);
    pool.submit(0,
                [&] {
                    return rt::fuse([&] { return gate.get_future(); })
                        .then([](int x) { CHECK(x == 42); })
                        .as_task();
                })
        .get();
}

void check_lifetime(rt::scheduler& pool) {
    rt::promise<int> gate;
    std::latch started{1};
    auto token = std::make_shared<int>(40);
    std::weak_ptr<int> owner = token;
    auto start = [&gate, &started, keep = std::move(token)] {
        CHECK(keep);
        auto input = gate.get_future();
        started.count_down();
        return input;
    };
    auto op = rt::fuse(std::move(start)).then([owner, add = std::make_unique<int>(1)](int x) {
        auto kept = owner.lock();
        CHECK(kept);
        return x + *kept + *add;
    });
    std::optional pending{std::move(op)};
    auto result =
        pool.submit(0, [&]() -> rt::task<int> { co_return co_await std::move(*pending); });
    started.wait();
    CHECK(pool.submit(0, waiting).get() == 1);
    pending.reset();
    CHECK(!owner.expired());
    gate.set_value(1);
    CHECK(result.get() == 42);
    CHECK(owner.expired());

    auto unused = []() -> rt::future<void> {
        CHECK(false);
        return {};
    };
    auto dropped = rt::fuse(unused).as_task();
}

void check_passthrough(rt::scheduler& pool) {
    pool.submit(0,
                []() -> rt::task<> {
                    rt::promise<std::unique_ptr<int>> source;
                    source.set_value(std::make_unique<int>(42));
                    auto result = co_await rt::fuse([&] { return source.get_future(); });
                    CHECK(*result == 42);

                    rt::promise<void> done;
                    done.set_value();
                    co_await rt::fuse([&] { return done.get_future(); });

                    rt::promise<int> first, second;
                    first.set_value(1);
                    second.set_value(2);
                    auto [a, b] = co_await rt::when_all{
                        rt::fuse([&] { return first.get_future(); }).as_task(),
                        rt::fuse([&] { return second.get_future(); }).as_task()};
                    CHECK(a == 1 && b == 2);
                })
        .get();
}

void check_submissions(rt::scheduler& pool) {
    pool.submit<rt::frame_stack_mode::enabled>(
            0,
            [&]() -> rt::task<> {
                const auto home = std::this_thread::get_id();
                for (std::size_t target : {0U, 1U}) {
                    auto start = [&, target] {
                        return pool.submit(target, [target]() -> rt::task<int> {
                            CHECK(rt::this_shard::id() == target);
                            co_return 41;
                        });
                    };
                    auto op = rt::fuse(start).then([home](int value) {
                        CHECK(std::this_thread::get_id() == home);
                        return value + 1;
                    });
                    CHECK(co_await std::move(op) == 42);
                }
            })
        .get();
}

void check_errors(rt::scheduler& pool) {
    auto never = [](int) {
        CHECK(false);
    };
    auto fail = []() -> rt::future<int> {
        throw std::domain_error("start");
    };
    auto factory = [&] {
        return rt::fuse(fail).then(never).as_task();
    };
    expect_throw<std::domain_error>([&] { pool.submit(0, factory).get(); });
    auto direct = [&]() -> rt::task<> {
        co_await rt::fuse(fail).then(never);
    };
    expect_throw<std::domain_error>([&] { pool.submit(0, direct).get(); });

    rt::promise<int> gate;
    auto suspended = pool.submit(0, [&]() -> rt::task<> {
        try {
            co_await rt::fuse([&] { return gate.get_future(); }).then(never);
            CHECK(false);
        } catch (const std::overflow_error&) {
        }
    });
    CHECK(pool.submit(0, waiting).get() == 1);
    gate.set_exception(std::make_exception_ptr(std::overflow_error("input")));
    suspended.get();
    CHECK(pool.submit(0, waiting).get() == 0);

    rt::promise<int> ready;
    ready.set_value(1);
    auto error = pool.submit(0, [&] {
        return rt::fuse([&] { return ready.get_future(); })
            .then([](int) -> int { throw std::range_error("step"); })
            .then(never)
            .as_task();
    });
    expect_throw<std::range_error>([&] { error.get(); });
}
} // namespace

int main() {
    rt::scheduler pool{2};
    for (auto make : {fn1, chained, deep}) {
        for (bool ready : {false, true}) {
            check_chain<rt::frame_stack_mode::enabled>(pool, ready, make);
            check_chain<rt::frame_stack_mode::disabled>(pool, ready, make);
        }
    }
    check_captures(pool);
    check_lifetime(pool);
    check_passthrough(pool);
    check_submissions(pool);
    check_errors(pool);
}
