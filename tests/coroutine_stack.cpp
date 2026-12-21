#include <okonomiyaki/runtime/scheduler.hpp>

#include "check.hpp"

#include <array>
#include <cstdint>
#include <fstream>
#include <optional>
#include <string>
#include <unistd.h>

namespace rt = okonomiyaki::runtime;

namespace {
using node = rt::detail::ready_node;
using page = rt::detail::coroutine_stack_page;

node* current() {
    auto* stack = rt::detail::dispatcher.stack;
    CHECK(stack);
    return stack->current;
}

template <class T = void>
node* running(node* parent) {
    auto* top = current();
    CHECK(top && top != parent && top->parent == parent);
    CHECK(top->handle);
    using handle = typename rt::task<T>::handle_type;
    CHECK(&handle::from_address(top->handle.address()).promise().node == top);
    return top;
}

#ifdef OKONOMIYAKI_ENABLE_COROUTINE_CALLERS
const auto& trace(node* n) {
    return reinterpret_cast<rt::detail::task_node*>(n)->callers;
}

rt::task<> check_caller(node* parent) {
    const auto& calls = trace(running(parent));
    CHECK(calls.count == 1 && calls.pcs[0]);
    CHECK(calls.creator && calls.creator == trace(parent).identity);
    co_return;
}

rt::task<> make_child(node* parent) {
    return check_caller(parent);
}

struct saved_task {
    std::optional<rt::task<>> child;
    std::uintptr_t address;
    unsigned long creator;
};

rt::task<> delayed_child(saved_task& saved) {
    auto* self = current();
    CHECK(trace(self).count == 1 && trace(self).creator == saved.creator);
    CHECK(trace(self->parent).identity != saved.creator);
    co_return;
}

rt::task<> make_delayed(saved_task& saved) {
    return delayed_child(saved);
}

rt::task<> recycled_creator(saved_task& saved) {
    auto* self = current();
    if (!saved.child) {
        saved.child = make_delayed(saved);
        saved.address = reinterpret_cast<std::uintptr_t>(self);
        saved.creator = trace(self).identity;
        CHECK(saved.creator);
    } else {
        CHECK(saved.address == reinterpret_cast<std::uintptr_t>(self));
        auto fresh = make_child(self);
        CHECK(trace(self).identity && trace(self).identity != saved.creator);
        co_await std::move(*saved.child);
        co_await std::move(fresh);
    }
}

rt::task<> check_creation_paths() {
    auto* self = current();
    auto deferred = make_child(self);
    for (int i = 0; i < 70; ++i) {
        co_await rt::this_shard::yield();
    }
    co_await std::move(deferred);
    co_await make_child(self).queued();
    co_await rt::when_all{make_child(self), make_child(self)};
    co_await make_child(self);
    auto factory = [self] {
        return check_caller(self);
    };
    co_await factory();

    saved_task saved{};
    co_await recycled_creator(saved);
    co_await recycled_creator(saved);
}
#endif

rt::task<> leaf(node* parent, bool fail = false) {
    auto* self = running(parent);
    // Both immediate yields and a return through the scheduler's quota.
    for (int i = 0; i < 70; ++i) {
        co_await rt::this_shard::yield();
        CHECK(running(parent) == self);
    }
    if (fail) {
        throw std::domain_error("leaf");
    }
}

rt::task<int> middle(node* parent) {
    auto* self = running<int>(parent);
    co_await leaf(self);
    CHECK(running<int>(parent) == self);
    co_return 42;
}

// Coroutine parameters are destroyed with the frame, after final_suspend.
struct check_release {
    node* expected;
    bool armed = false;
    ~check_release() {
        if (armed) {
            CHECK(current() == expected);
        }
    }
};

rt::task<> retiring(check_release guard) {
    running(guard.expected);
    guard.armed = true;
    co_return;
}

rt::task<> reused(node* parent, std::uintptr_t& address) {
    address = reinterpret_cast<std::uintptr_t>(running(parent));
    co_return;
}

rt::task<> nested(rt::scheduler& pool, node* parent) {
    auto* self = running(parent);
    CHECK(co_await middle(self) == 42);
    CHECK(running(parent) == self);
    co_await leaf(self).queued();
    CHECK(running(parent) == self);

    // Put a peer ahead of the queued child. The peer is a new logical root.
    auto peer = pool.submit(0, [] { return leaf(nullptr); });
    CHECK(current() == self);
    co_await leaf(self).queued();
    CHECK(running(parent) == self);
    co_await std::move(peer);
    CHECK(running(parent) == self);

    co_await rt::when_all{leaf(self), leaf(self), retiring({self})};
    CHECK(running(parent) == self);
    co_await rt::when_all{std::array{leaf(self), leaf(self)}};
    CHECK(running(parent) == self);
    co_await retiring({self});
    co_await retiring({self}).queued();
    enum class call { direct, queued, group };
    for (auto kind : {call::direct, call::queued, call::group}) {
        try {
            if (kind == call::direct) {
                co_await leaf(self, true);
            } else if (kind == call::queued) {
                co_await leaf(self, true).queued();
            } else {
                co_await rt::when_all{leaf(self, true), leaf(self)};
            }
            CHECK(false);
        } catch (const std::domain_error&) {
            CHECK(running(parent) == self);
#ifdef OKONOMIYAKI_ENABLE_COROUTINE_CALLERS
            CHECK(rt::detail::dispatcher.actor_frame == __builtin_frame_address(0));
#endif
        }
    }

    std::uintptr_t child = 0, root = 0;
    co_await reused(self, child);
    const auto hits = rt::this_shard::frame_stats().hits;
    co_await pool.submit(0, [&root] { return reused(nullptr, root); });
    CHECK(rt::this_shard::frame_stats().hits > hits && child == root);
    CHECK(running(parent) == self);

    for (std::size_t id : {0U, 1U}) {
        co_await pool.submit(id, [] {
            CHECK(!current());
            return retiring({nullptr});
        });
        CHECK(running(parent) == self);
        co_await pool.submit(id, [] { return leaf(nullptr); });
        CHECK(running(parent) == self);
        try {
            co_await pool.submit(id, []() -> rt::task<> {
                CHECK(!current());
                throw std::domain_error("factory");
            });
            CHECK(false);
        } catch (const std::domain_error&) {
            CHECK(running(parent) == self);
        }
    }

    rt::promise<void> ready;
    ready.set_value();
    co_await rt::when_all{ready.get_future()};
    CHECK(running(parent) == self);
    co_await rt::when_all{pool.submit(0, [] { return leaf(nullptr); })};
    CHECK(running(parent) == self);
}

enum class wait_kind { direct, group, mixed };

rt::task<> wait(node* parent, rt::future<void> result, wait_kind kind) {
    auto* self = running(parent);
    if (kind == wait_kind::direct) {
        co_await std::move(result);
    } else if (kind == wait_kind::group) {
        co_await rt::when_all{std::move(result)};
    } else {
        co_await rt::when_all{retiring({self}), std::move(result)};
    }
    CHECK(running(parent) == self);
    CHECK(rt::this_shard::id() == 0);
#ifdef OKONOMIYAKI_ENABLE_COROUTINE_CALLERS
    co_await make_child(self);
#endif
}

void check_wakeup(rt::scheduler& pool, bool external, wait_kind kind) {
    rt::promise<void> event;
    auto done = pool.submit(0, [&]() -> rt::task<> {
        auto* root = running(nullptr);
        co_await wait(root, event.get_future(), kind);
        CHECK(running(nullptr) == root);
    });
    // A FIFO barrier guarantees that the consumer has actually suspended.
    pool.submit(0,
                [] {
                    CHECK(!current());
                    return retiring({nullptr});
                })
        .get();
    CHECK(!done.is_ready());
    if (external) {
        event.set_value();
    } else {
        pool.submit(1,
                    [&]() -> rt::task<> {
                        auto* producer = running(nullptr);
                        event.set_value();
                        CHECK(current() == producer);
                        co_return;
                    })
            .get();
    }
    done.get();
}

std::size_t mapped_pages() {
    std::ifstream maps("/proc/self/maps");
    CHECK(maps);
    std::size_t count = 0;
    for (std::string line; std::getline(maps, line);) {
        count += line.contains("[anon:" OKONOMIYAKI_STACK_NAME);
    }
    return count;
}

void check_workers(std::size_t capacity) {
    std::array<page*, 2> pages{};
    rt::scheduler_options options;
    options.ring_capacity = capacity;
    options.make_pollers = [&](std::size_t id) {
        auto* stack = rt::detail::dispatcher.stack;
        CHECK(stack && stack->version == OKONOMIYAKI_STACK_VERSION);
#ifdef OKONOMIYAKI_ENABLE_COROUTINE_CALLERS
        CHECK(stack->features == OKONOMIYAKI_STACK_CALLERS);
#else
        CHECK(!stack->features);
#endif
        CHECK(stack->tid == static_cast<unsigned>(gettid()) && !current());
        CHECK(reinterpret_cast<std::uintptr_t>(stack) % OKONOMIYAKI_STACK_PAGE_SIZE == 0);
        pages[id] = stack;
        std::vector<rt::poller> pollers;
        pollers.emplace_back([](rt::poll_phase phase) noexcept {
            CHECK(!current());
            return phase == rt::poll_phase::running ? rt::poll_result::idle
                                                    : rt::poll_result::drained;
        });
        return pollers;
    };
    rt::scheduler pool{2, options};
    CHECK(mapped_pages() == 2 && pages[0] != pages[1]);
#ifdef OKONOMIYAKI_ENABLE_COROUTINE_CALLERS
    pool.submit(0, check_creation_paths).get();
#endif
    pool.submit(0,
                [&]() -> rt::task<> {
                    auto* root = running(nullptr);
                    co_await nested(pool, root);
                    CHECK(running(nullptr) == root);
                })
        .get();
    for (auto kind : {wait_kind::direct, wait_kind::group, wait_kind::mixed}) {
        check_wakeup(pool, true, kind);
        check_wakeup(pool, false, kind);
    }
    pool.shutdown();
    CHECK(mapped_pages() == 0);
}
} // namespace

int main() {
    check_workers(128);
    check_workers(0);
    rt::scheduler_options options;
    options.make_pollers = [](std::size_t) -> std::vector<rt::poller> {
        CHECK(!current());
        throw std::runtime_error("startup failure");
    };
    expect_throw<std::runtime_error>([&] { rt::scheduler fails{2, options}; });
    CHECK(mapped_pages() == 0);
}
