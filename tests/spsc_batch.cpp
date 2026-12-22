#include <okonomiyaki/runtime/scheduler.hpp>
#include <okonomiyaki/runtime/spsc_queue.hpp>

#include "check.hpp"

#include <concepts>
#include <cstddef>
#include <memory>
#include <optional>
#include <span>
#include <stdexcept>
#include <type_traits>
#include <utility>

namespace rt = okonomiyaki::runtime;

namespace {
using queue = rt::spsc_queue<int, 4>;
using operation = decltype(std::declval<queue&>().peek_batch());
using awaiter =
    decltype(std::declval<rt::task<>::promise_type&>().await_transform(std::declval<operation>()));
static_assert(std::same_as<decltype(std::declval<awaiter&>().await_resume()), std::span<int>>);
static_assert(!std::is_copy_constructible_v<operation> && !rt::detail::step_value<operation>);

rt::task<> check_ranges() {
    queue q;
    q.consume(0);
    auto peek = q.peek_batch();
    CHECK(co_await q.push(1));
    CHECK(co_await q.push(2));
    expect_throw<std::out_of_range>([&] { q.consume(1); });
    auto first = co_await std::move(peek);
    CHECK(first.size() == 2 && first[0] == 1 && first[1] == 2);
    try {
        co_await std::move(peek);
        CHECK(false);
    } catch (const std::logic_error&) {
    }
    CHECK(co_await q.push(3));
    CHECK(co_await q.push(4));
    // Later arrivals must not expand the range made available to consume().
    expect_throw<std::out_of_range>([&] { q.consume(3); });
    CHECK(q.full() && first[1] == 2);
    first[1] = 20;
    auto* second = &first[1];
    q.consume(1);
    auto next = co_await q.peek_batch();
    CHECK(next.size() == 3 && next.data() == second && next.front() == 20);
    q.consume(1);
    q.consume(1);
    CHECK(q.size() == 1 && next.back() == 4);
    CHECK(co_await q.push(5));
    CHECK(co_await q.push(6));
    q.close();
    auto tail = co_await q.peek_batch();
    CHECK(tail.size() == 1 && tail[0] == 4);
    expect_throw<std::out_of_range>([&] { q.consume(2); });
    q.consume(1);
    auto start = co_await q.peek_batch();
    CHECK(start.size() == 2 && start[0] == 5 && start[1] == 6);
    CHECK((co_await q.pop()) == 5);
    expect_throw<std::out_of_range>([&] { q.consume(1); });
    CHECK((co_await q.peek_batch()).front() == 6);
    q.consume(1);
    CHECK((co_await q.peek_batch()).empty());

    rt::spsc_queue<std::unique_ptr<int>, 1> pointers;
    CHECK(co_await pointers.push(std::make_unique<int>(7)));
    auto items = co_await pointers.peek_batch();
    auto retained = std::move(items.front());
    pointers.consume(1);
    CHECK(retained && *retained == 7);

    queue mixed;
    CHECK(co_await mixed.push(8));
    CHECK(co_await mixed.push(9));
    CHECK((co_await mixed.peek_batch()).size() == 2);
    int out = 0;
    CHECK((co_await mixed.pop(out)) && out == 8);
    expect_throw<std::out_of_range>([&] { mixed.consume(1); });
    CHECK((co_await mixed.pop()) == 9);
}

// The first push schedules the batch reader. The producer can fill the
// ring and block again before the reader actually resumes.
rt::task<> check_backpressure() {
    rt::spsc_queue<int> q{3};
    bool sent = false;
    auto read = [&]() -> rt::task<> {
        auto batch = co_await q.peek_batch();
        CHECK(batch.size() == 3 && batch[0] == 1 && batch[1] == 2 && batch[2] == 3);
        CHECK(rt::detail::dispatcher.suspended == 1);
        q.consume(0);
        expect_throw<std::out_of_range>([&] { q.consume(4); });
        co_await rt::this_shard::yield();
        CHECK(!sent && q.full() && rt::detail::dispatcher.suspended == 1);
        q.consume(2);
        CHECK(q.size() == 2 && !sent && batch[2] == 3);
        q.close();
        q.consume(1);
        auto last = co_await q.peek_batch();
        CHECK(last.size() == 1 && last[0] == 4);
        q.consume(1);
        CHECK((co_await q.peek_batch()).empty());
    };
    auto write = [&]() -> rt::task<> {
        CHECK(rt::detail::dispatcher.suspended == 1);
        for (int i = 1; i <= 4; ++i) {
            CHECK(co_await q.push(i));
        }
        sent = true;
    };
    co_await rt::when_all{read(), write()};
    CHECK(sent && !rt::detail::dispatcher.suspended);
}

struct close_on_discard {
    using channel = rt::spsc_queue<close_on_discard, 1>;
    channel* owner;
    explicit close_on_discard(channel& q) : owner(&q) {}
    close_on_discard(close_on_discard&& other) noexcept
        : owner(std::exchange(other.owner, nullptr)) {}
    ~close_on_discard() {
        if (owner) {
            owner->close();
        }
    }
};

rt::task<> check_close(bool close_first) {
    close_on_discard::channel q;
    auto produce = [&]() -> rt::task<> {
        CHECK(co_await q.push(q));
        CHECK((co_await q.push(q)) == !close_first);
    };
    auto consume = [&]() -> rt::task<> {
        auto batch = co_await q.peek_batch();
        CHECK(batch.size() == 1 && rt::detail::dispatcher.suspended == 1);
        if (close_first) {
            q.close();
        }
        CHECK(batch[0].owner == &q);
        // Closing in a destructor must not also reject an accepted refill.
        q.consume(1);
        CHECK(q.closed() && !rt::detail::dispatcher.suspended);
        auto last = co_await q.peek_batch();
        CHECK(last.empty() == close_first);
        q.consume(last.size());
        CHECK((co_await q.peek_batch()).empty());
    };
    co_await rt::when_all{produce(), consume()};
}

// Count actual object moves and destructions, including a handoff to a
// waiting reader. The payload is over-aligned and cannot be assigned.
struct alignas(64) item {
    struct stats {
        int moves = 0;
        int destroyed = 0;
    };
    stats* counts;
    explicit item(stats& s) : counts(&s) {}
    item(item&& from) noexcept : counts(std::exchange(from.counts, nullptr)) { ++counts->moves; }
    ~item() {
        if (counts) {
            ++counts->destroyed;
        }
    }
};

template <class Queue>
rt::task<> check_lifetimes(Queue& q, item::stats& counts) {
    auto read = [&]() -> rt::task<> {
        auto batch = co_await q.peek_batch();
        CHECK(batch.size() == 2 && counts.moves == 2 && counts.destroyed == 0);
        CHECK(batch[0].counts == &counts && batch[1].counts == &counts);
        auto* second = &batch[1];
        q.consume(1);
        CHECK(counts.destroyed == 1);
        auto rest = co_await q.peek_batch();
        CHECK(rest.size() == 1 && rest.data() == second);
        CHECK(counts.moves == 2);
        // The remaining element belongs to the queue until destruction.
    };
    auto write = [&]() -> rt::task<> {
        CHECK(co_await q.push(counts));
        CHECK(co_await q.push(counts));
        q.close();
    };
    co_await rt::when_all{read(), write()};
}

rt::task<> check_cancel(bool deliver) {
    std::optional<queue> q{std::in_place};
    std::optional pending{q->peek_batch()};
    auto wait = [&]() -> rt::task<> {
        CHECK((co_await std::move(*pending)).empty());
        CHECK(!q);
    };
    auto stop = [&]() -> rt::task<> {
        pending.reset();
        try {
            co_await q->pop();
            CHECK(false);
        } catch (const std::logic_error&) {
        }
        if (deliver) {
            CHECK(co_await q->push(42));
            q->close();
            q->close();
        }
        try {
            // An already scheduled reader still owns the next batch.
            co_await q->peek_batch();
            CHECK(false);
        } catch (const std::logic_error&) {
        }
        q.reset();
    };
    co_await rt::when_all{wait(), stop()};
    CHECK(!rt::detail::dispatcher.suspended);
}

// Both links are live. The reader has already been scheduled, while the
// writer still needs its pending push to be rejected and scheduled once.
rt::task<> check_destroy_full() {
    std::optional<rt::spsc_queue<int, 1>> q{std::in_place};
    auto read = [&]() -> rt::task<> {
        CHECK((co_await q->peek_batch()).empty());
        CHECK(!q);
    };
    auto write = [&]() -> rt::task<> {
        CHECK(co_await q->push(1));
        CHECK(!(co_await q->push(2)));
        CHECK(!q);
    };
    auto destroy = [&]() -> rt::task<> {
        CHECK(q->full() && rt::detail::dispatcher.suspended == 1);
        q.reset();
        co_return;
    };
    co_await rt::when_all{read(), write(), destroy()};
    CHECK(!rt::detail::dispatcher.suspended);
}

template <class Queue>
rt::task<> stream(Queue& q) {
    constexpr int count = 4097;
    auto write = [&]() -> rt::task<> {
        for (int i = 0; i < count; ++i) {
            CHECK(co_await q.push(i));
        }
        q.close();
    };
    auto read = [&]() -> rt::task<> {
        int n = 0;
        for (;;) {
            auto batch = co_await q.peek_batch();
            if (batch.empty()) {
                break;
            }
            for (int value : batch) {
                CHECK(value == n++);
            }
            q.consume(batch.size());
        }
        CHECK(n == count && q.closed() && q.empty());
    };
    auto first = write();
    auto second = read();
    const auto frames = rt::this_shard::frame_stats().requests;
    const auto futures = rt::this_shard::transport().future_allocations;
    co_await rt::when_all{std::move(first), std::move(second)};
    CHECK(rt::this_shard::frame_stats().requests == frames);
    CHECK(rt::this_shard::transport().future_allocations == futures);
}

rt::task<> run() {
    co_await check_ranges();
    co_await check_backpressure();
    co_await check_close(false);
    co_await check_close(true);
    co_await check_cancel(false);
    co_await check_cancel(true);
    co_await check_destroy_full();
    item::stats counts;
    {
        rt::spsc_queue<item, 3> fixed;
        co_await check_lifetimes(fixed, counts);
    }
    CHECK(counts.destroyed == 2);
    counts = {};
    {
        rt::spsc_queue<item> dynamic{3};
        co_await check_lifetimes(dynamic, counts);
    }
    CHECK(counts.destroyed == 2);
    rt::spsc_queue<int, 1> one;
    queue four;
    rt::spsc_queue<int> seven{7};
    co_await stream(one);
    co_await stream(four);
    co_await stream(seven);
}
} // namespace

int main() {
    rt::scheduler pool{2};
    pool.submit<rt::frame_stack_mode::disabled>(0, run).get();
    pool.submit<rt::frame_stack_mode::enabled>(0, run).get();
    queue q;
    pool.submit(0,
                [&]() -> rt::task<> {
                    CHECK(co_await q.push(1));
                    CHECK((co_await q.peek_batch()).size() == 1);
                })
        .get();
    auto wrong = pool.submit(1, [&]() -> rt::task<> {
        expect_throw<std::logic_error>([&] { q.consume(1); });
        co_await q.peek_batch();
    });
    expect_throw<std::logic_error>([&] { wrong.get(); });
    pool.submit(0,
                [&]() -> rt::task<> {
                    q.consume(1);
                    co_return;
                })
        .get();
    CHECK(q.empty());
}
