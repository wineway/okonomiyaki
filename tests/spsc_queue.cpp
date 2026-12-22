#include <okonomiyaki/runtime/scheduler.hpp>
#include <okonomiyaki/runtime/spsc_queue.hpp>

#include "check.hpp"

#include <array>
#include <concepts>
#include <cstddef>
#include <memory>
#include <optional>
#include <stdexcept>
#include <thread>
#include <type_traits>
#include <utility>
#include <vector>

namespace rt = okonomiyaki::runtime;

namespace {
using queue = rt::spsc_queue<int, 1>;
using sender = decltype(std::declval<queue&>().push(1));
using receiver = decltype(std::declval<queue&>().pop());
using into = decltype(std::declval<queue&>().pop(std::declval<int&>()));
template <class Operation>
using operation_result = decltype(std::declval<rt::task<>::promise_type&>()
                                      .await_transform(std::declval<Operation>())
                                      .await_resume());
static_assert(!std::is_move_constructible_v<queue> && !std::is_copy_constructible_v<queue>);
static_assert(!std::is_copy_constructible_v<sender> && !std::is_copy_constructible_v<receiver> &&
              !std::is_copy_constructible_v<into>);
static_assert(std::same_as<operation_result<sender>, bool> &&
              std::same_as<operation_result<into>, bool>);
static_assert(std::same_as<operation_result<receiver>, std::optional<int>>);
static_assert(!rt::detail::step_value<sender> && !rt::detail::step_value<receiver> &&
              !rt::detail::step_value<into>);

rt::task<> check_ready() {
    queue q;
    CHECK(q.empty() && !q.closed() && q.capacity() == 1);
    auto send = q.push(1);
    CHECK(q.empty());
    CHECK(co_await std::move(send));
    auto read = q.pop();
    CHECK(q.full());
    CHECK((co_await std::move(read)) == 1);
    try {
        co_await std::move(send);
        CHECK(false);
    } catch (const std::logic_error&) {
    }
    CHECK(q.empty());
    q.close();
    q.close();
    CHECK(q.closed() && !(co_await q.push(2)));
    CHECK(!(co_await q.pop()));
    int sentinel = 42;
    CHECK(!(co_await q.pop(sentinel)) && sentinel == 42);

    // A false value or a null pointer is distinct from end of stream.
    rt::spsc_queue<bool> bits{1};
    CHECK(co_await bits.push(false));
    CHECK((co_await bits.pop()) == false);
    rt::spsc_queue<void*> pointers{1};
    CHECK(co_await pointers.push(nullptr));
    CHECK((co_await pointers.pop()) == nullptr);
    rt::spsc_queue<std::unique_ptr<int>, 2> items;
    std::unique_ptr<int> out;
    auto read_into = items.pop(out);
    CHECK(co_await items.push(std::make_unique<int>(7)));
    items.close();
    CHECK(co_await std::move(read_into));
    CHECK(out && *out == 7 && !(co_await items.pop(out)));
    CHECK(out && *out == 7);

    expect_throw<std::bad_alloc>(
        [] { rt::spsc_queue<char> oversized{rt::this_shard::memory_stats().capacity_bytes + 1}; });
}

// Each task takes the first turn in one run. Every transfer runs on the same
// frame even when producer and consumer repeatedly block on opposite ends.
template <class Queue>
rt::task<> transfer(Queue& q, bool reader_first) {
    constexpr int count = 4097;
    auto produce = [&]() -> rt::task<> {
#ifdef OKONOMIYAKI_ENABLE_COROUTINE_STACK
        auto* node = rt::detail::dispatcher.stack->current;
        CHECK(node && node->parent);
#endif
        for (int i = 0; i < count; ++i) {
            CHECK(co_await q.push(i));
            CHECK(q.size() <= q.capacity());
#ifdef OKONOMIYAKI_ENABLE_COROUTINE_STACK
            CHECK(rt::detail::dispatcher.stack->current == node);
#endif
        }
        q.close();
    };
    auto consume = [&]() -> rt::task<> {
        int n = 0;
        if (reader_first) {
            int item = -1;
            while (co_await q.pop(item)) {
                CHECK(item == n++);
            }
            CHECK(item == count - 1);
        } else {
            while (auto item = co_await q.pop()) {
                CHECK(*item == n++);
            }
        }
        CHECK(n == count);
    };
    auto first = reader_first ? consume() : produce();
    auto second = reader_first ? produce() : consume();
    const auto frames = rt::this_shard::frame_stats().requests;
    const auto states = rt::this_shard::transport().future_allocations;
    co_await rt::when_all{std::move(first), std::move(second)};
    CHECK(q.closed() && q.empty());
    CHECK(rt::detail::dispatcher.suspended == 0);
    CHECK(rt::this_shard::frame_stats().requests == frames);
    CHECK(rt::this_shard::transport().future_allocations == states);
}

rt::task<> check_ring() {
    for (bool reader_first : {false, true}) {
        queue one;
        co_await transfer(one, reader_first);
        rt::spsc_queue<int, 3> three;
        co_await transfer(three, reader_first);
        rt::spsc_queue<int> dynamic{7};
        CHECK(dynamic.capacity() == 7);
        co_await transfer(dynamic, reader_first);
    }
}

enum class action { transfer, close, destroy };
enum class endpoint { push, pop, pop_into };

// Both ends can finish before the parked coroutine gets another turn.
// In particular, close must not revoke a push that already obtained a slot.
rt::task<> check_parked(endpoint operation, action how) {
    std::optional<queue> q{std::in_place};
    const bool sending = operation == endpoint::push;
    int out = -1;
    bool resumed = false;
    auto parked = [&]() -> rt::task<> {
        if (sending) {
            CHECK(co_await q->push(1));
            CHECK((co_await q->push(2)) == (how == action::transfer));
        } else if (operation == endpoint::pop_into) {
            CHECK((co_await q->pop(out)) == (how == action::transfer));
            CHECK(out == (how == action::transfer ? 2 : -1));
        } else {
            auto item = co_await q->pop();
            CHECK(item == (how == action::transfer ? std::optional{2} : std::nullopt));
        }
        CHECK(rt::detail::dispatcher.suspended == 0);
        resumed = true;
    };
    auto peer = [&]() -> rt::task<> {
        CHECK(!resumed && rt::detail::dispatcher.suspended == 1);
        if (how == action::transfer) {
            if (sending) {
                CHECK((co_await q->pop()) == 1);
                CHECK(q->full());
            } else {
                CHECK(co_await q->push(2));
                CHECK(q->empty()); // Delivered straight to the consumer.
            }
        }
        if (how != action::destroy) {
            q->close();
            q->close();
            if (sending) {
                CHECK((co_await q->pop()) == (how == action::transfer ? 2 : 1));
            }
            CHECK(!(co_await q->pop()));
            CHECK(!(co_await q->push(3)));
        }
        q.reset();
        CHECK(!resumed && out == -1);
    };
    co_await rt::when_all{parked(), peer()};
    CHECK(resumed);
}

rt::task<> check_duplicate(bool sending) {
    queue q;
    if (sending) {
        CHECK(co_await q.push(1));
    }
    auto original = [&]() -> rt::task<> {
        if (sending) {
            CHECK(co_await q.push(2));
        } else {
            CHECK((co_await q.pop()) == 1);
        }
    };
    auto other = [&]() -> rt::task<> {
        try {
            if (sending) {
                co_await q.push(3);
            } else {
                co_await q.pop();
            }
            CHECK(false);
        } catch (const std::logic_error&) {
            CHECK(rt::detail::dispatcher.suspended == 1);
        }
        if (sending) {
            CHECK((co_await q.pop()) == 1);
            CHECK((co_await q.pop()) == 2);
        } else {
            try {
                co_await q.peek_batch();
                CHECK(false);
            } catch (const std::logic_error&) {
                CHECK(rt::detail::dispatcher.suspended == 1);
            }
            CHECK(co_await q.push(1));
        }
    };
    co_await rt::when_all{original(), other()};
    CHECK(q.empty() && rt::detail::dispatcher.suspended == 0);
}

// The source operation can disappear before a full queue has room.
rt::task<> check_named_push() {
    rt::spsc_queue<std::unique_ptr<int>, 1> q;
    CHECK(co_await q.push(nullptr));
    std::optional pending{q.push(std::make_unique<int>(9))};
    auto producer = [&]() -> rt::task<> {
        CHECK(co_await std::move(*pending));
    };
    auto consumer = [&]() -> rt::task<> {
        CHECK(rt::detail::dispatcher.suspended == 1);
        pending.reset();
        std::unique_ptr<int> item;
        CHECK(co_await q.pop(item));
        CHECK(!item);
        CHECK(co_await q.pop(item));
        CHECK(item && *item == 9);
    };
    co_await rt::when_all{producer(), consumer()};
}

struct explicit_move {
    std::array<int, 8> data;
    explicit explicit_move(int value) : data{value} {}
    explicit explicit_move(explicit_move&&) noexcept = default;
    explicit_move(const explicit_move&) = delete;
};
static_assert(std::is_trivially_copyable_v<explicit_move>);

// A large pop reads from the ring only if it didn't suspend. Neither a
// named operation nor the queue has to survive an already completed handoff.
rt::task<> check_packets() {
    rt::spsc_queue<explicit_move, 1> movable;
    CHECK(co_await movable.push(explicit_move{42}));
    CHECK((co_await movable.pop())->data.front() == 42);

    using packet = std::array<int, 16>;
    std::optional<rt::spsc_queue<packet, 2>> q{std::in_place};
    packet expected{};
    expected.front() = 1;
    expected.back() = 2;
    auto source = expected;
    auto send = q->push(source);
    source.fill(-1);
    CHECK(co_await std::move(send));
    CHECK((co_await q->pop()) == expected);

    std::optional pending{q->pop()};
    auto reader = [&]() -> rt::task<> {
        CHECK((co_await std::move(*pending)) == expected);
    };
    auto writer = [&]() -> rt::task<> {
        CHECK(rt::detail::dispatcher.suspended == 1);
        pending.reset();
        CHECK(co_await q->push(expected));
        q.reset();
    };
    co_await rt::when_all{reader(), writer()};
}

struct move_probe {
    struct source {
        rt::spsc_queue<move_probe, 1>* close_on_move = nullptr;
        int moves = 0;
    };

    source& origin;
    explicit move_probe(source& s) : origin(s) {}
    move_probe(move_probe&& other) noexcept : origin(other.origin) {
        ++origin.moves;
        if (origin.close_on_move) {
            origin.close_on_move->close();
        }
    }
};

rt::task<> check_push_moves() {
    rt::spsc_queue<move_probe, 1> q;
    move_probe::source first, second{&q};
    CHECK(co_await q.push(first));
    CHECK(first.moves == 1); // Straight from the lazy operation into the ring.
    // Moving into a blocked sender can close the queue before it parks.
    CHECK(!(co_await q.push(second)));
    CHECK(q.closed() && q.full() && !rt::detail::dispatcher.suspended);
    auto item = co_await q.pop();
    CHECK(item && &item->origin == &first);
}

// No default constructor, copying or move assignment. Count payloads through
// handoff, ring reuse, rejected pushes and destruction of an undrained queue.
struct payload {
    int* live;
    int number;
    payload(int& count, int n) : live(&count), number(n) { ++*live; }
    payload(payload&& x) noexcept : live(std::exchange(x.live, nullptr)), number(x.number) {}
    ~payload() {
        if (live) {
            --*live;
        }
    }
};

template <class T>
concept can_pop_into = requires(rt::spsc_queue<T, 1>& q, T& out) { q.pop(out); };
static_assert(!can_pop_into<payload>);

rt::task<> check_payloads() {
    int live = 0;
    {
        rt::spsc_queue<payload> q{1};
        auto producer = [&]() -> rt::task<> {
            for (int i = 0; i < 4; ++i) {
                auto send = q.push(payload{live, i});
                CHECK((co_await std::move(send)) == (i != 3));
            }
        };
        auto consumer = [&]() -> rt::task<> {
            for (int i = 0; i < 2; ++i) {
                auto p = co_await q.pop();
                CHECK(p && p->number == i);
            }
            co_await rt::this_shard::yield();
            q.close();
        };
        co_await rt::when_all{consumer(), producer()};
        CHECK(live == 1 && q.full());
    }
    CHECK(live == 0);
}

struct close_token {
    using channel = rt::spsc_queue<close_token, 1>;
    channel& target;
    bool moved = false;

    explicit close_token(channel& q) : target(q) {}
    close_token(close_token&& other) noexcept : target(other.target) { other.moved = true; }
    ~close_token() {
        if (moved) {
            target.close();
        }
    }
};

rt::task<> check_close_during_handoff() {
    close_token::channel q;
    auto receive = [&]() -> rt::task<> {
        auto item = co_await q.pop();
        CHECK(item && q.closed());
    };
    auto send = [&]() -> rt::task<> {
        // Destruction of the moved-from token closes the queue inside push.
        CHECK(co_await q.push(close_token{q}));
        CHECK(q.closed());
    };
    co_await rt::when_all{receive(), send()};
    CHECK(rt::detail::dispatcher.suspended == 0);
}

rt::task<> run() {
    co_await check_ready();
    co_await check_ring();
    for (auto operation : {endpoint::push, endpoint::pop, endpoint::pop_into}) {
        for (auto how : {action::transfer, action::close, action::destroy}) {
            co_await check_parked(operation, how);
        }
    }
    co_await check_duplicate(false);
    co_await check_duplicate(true);
    co_await check_named_push();
    co_await check_packets();
    co_await check_push_moves();
    co_await check_payloads();
    co_await check_close_during_handoff();
}

// Unlike when_all branches these roots keep distinct LIFO stacks. Waking the
// peer must not cause it to inherit the current producer's or consumer's chain.
void check_root_stacks(rt::scheduler& pool) {
    queue q;
    constexpr auto mode = rt::frame_stack_mode::enabled;
    auto producer = pool.submit<mode>(0, [&]() -> rt::task<> {
        auto* chain = rt::detail::dispatcher.chain;
        CHECK(chain);
        for (int i = 0; i < 256; ++i) {
            CHECK(co_await q.push(i));
            CHECK(rt::detail::dispatcher.chain == chain);
        }
        q.close();
    });
    auto consumer = pool.submit<mode>(0, [&]() -> rt::task<> {
        auto* chain = rt::detail::dispatcher.chain;
        CHECK(chain);
        int n = 0;
        while (auto item = co_await q.pop()) {
            CHECK(*item == n++);
            CHECK(rt::detail::dispatcher.chain == chain);
        }
        CHECK(n == 256);
    });
    producer.get();
    consumer.get();
}

void check_affinity(rt::scheduler& pool) {
    rt::spsc_queue<int> q{2};
    pool.submit(0, [&]() -> rt::task<> { CHECK(co_await q.push(8)); }).get();
    expect_throw<std::logic_error>([&] { q.close(); });
    auto wrong = pool.submit(1, [&]() -> rt::task<> { co_await q.pop(); });
    expect_throw<std::logic_error>([&] { wrong.get(); });
    pool.submit(0,
                [&]() -> rt::task<> {
                    q.close();
                    CHECK((co_await q.pop()) == 8);
                })
        .get();
}

void check_shutdown(bool batch) {
    queue q;
    rt::scheduler_options options;
    options.make_pollers = [&](std::size_t) {
        std::vector<rt::poller> pollers;
        pollers.emplace_back([&](rt::poll_phase phase) noexcept {
            // Polling precedes local dispatch. The accepted task may not
            // have started yet on the first draining pass.
            if (phase == rt::poll_phase::running || !rt::detail::dispatcher.suspended) {
                // Let the thread requesting shutdown run even under Memcheck.
                std::this_thread::yield();
                return rt::poll_result::idle;
            }
            CHECK(rt::detail::dispatcher.suspended == 1);
            q.close();
            return rt::poll_result::drained;
        });
        return pollers;
    };
    rt::scheduler pool{1, options};
    auto result = pool.submit(0, [&]() -> rt::task<bool> {
        if (batch) {
            co_return (co_await q.peek_batch()).empty();
        }
        co_return !(co_await q.pop());
    });
    pool.shutdown();
    CHECK(result.get());
}
} // namespace

int main() {
    expect_throw<std::invalid_argument>([] { rt::spsc_queue<int> q{0}; });
    rt::scheduler pool{2};
    pool.submit<rt::frame_stack_mode::disabled>(0, run).get();
    pool.submit<rt::frame_stack_mode::enabled>(0, run).get();
    check_root_stacks(pool);
    check_affinity(pool);
    check_shutdown(false);
    check_shutdown(true);
}
