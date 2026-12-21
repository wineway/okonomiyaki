#include <okonomiyaki/runtime/scheduler.hpp>

#include "check.hpp"

#include <csignal>
#include <cstdlib>
#include <exception>
#include <optional>
#include <string_view>
#include <thread>
#include <vector>

namespace rt = okonomiyaki::runtime;

namespace {
void expect_violation() {
#ifdef NDEBUG
    std::set_terminate([] { std::_Exit(std::current_exception() ? EXIT_FAILURE : EXIT_SUCCESS); });
#else
    std::set_terminate([] { std::_Exit(EXIT_FAILURE); });
    std::signal(SIGABRT, [](int) { std::_Exit(EXIT_SUCCESS); });
#endif
}

// Without this boundary Clang can embed a child in the parent, leaving
// just one real allocation and no pair of stack frames to pop out of order.
[[gnu::noinline]] rt::task<> child(bool may_run = true) {
    if (!may_run) {
        std::_Exit(EXIT_FAILURE);
    }
    co_await rt::this_shard::yield();
}

rt::task<> violate(rt::scheduler& pool, std::string_view test) {
    const auto before = rt::this_shard::frame_stats().stack_frames;
    auto first = child(test != "foreign");
    CHECK(rt::this_shard::frame_stats().stack_frames == before + 1);
    if (test == "order" || test == "group_order" || test == "vector_order") {
        auto second = child();
        CHECK(rt::this_shard::frame_stats().stack_frames == before + 2);
        if (test == "group_order") {
            rt::when_all group{std::move(second), std::move(first)};
            expect_violation();
            co_await std::move(group);
        } else if (test == "vector_order") {
            std::vector<rt::task<>> items;
            items.push_back(std::move(second));
            items.push_back(std::move(first));
            expect_violation();
            co_await rt::when_all{std::move(items)};
        } else {
            expect_violation();
            co_await std::move(first);
        }
        std::_Exit(EXIT_FAILURE);
    } else if (test == "foreign") {
        // A factory must not smuggle a frame into a different root either.
        expect_violation();
        co_await pool.submit(0, [&] { return std::move(first); });
        std::_Exit(EXIT_FAILURE);
    } else if (test == "cross_thread") {
        std::thread other([&] {
            auto local = std::move(first);
            expect_violation();
        });
        other.join();
        std::_Exit(EXIT_FAILURE);
    }
}
} // namespace

int main(int argc, char** argv) {
    if (argc != 2) {
        return EXIT_FAILURE;
    }
    rt::scheduler pool{1};
    std::optional<rt::task<>> saved;
    const std::string_view test{argv[1]};
    if (test == "root_order") {
        pool.submit<rt::frame_stack_mode::enabled>(0, [] { return child(); }).get();
    }
    pool.submit<rt::frame_stack_mode::enabled>(
            0,
            [&] {
                if (test == "root_order") {
                    // The root must obey the same pop order as its children,
                    // including when the chain reuses a cached stack.
                    auto root = child();
                    saved.emplace(child());
                    CHECK(rt::this_shard::frame_stats().stack_frames == 3);
                    CHECK(rt::this_shard::frame_stats().stack_allocations == 1);
                    expect_violation();
                    return root;
                }
                if (test == "escape") {
                    // Put a live task below the root. The root itself pops normally,
                    // so only closing the chain can detect the escaped frame.
                    saved.emplace(child());
                    CHECK(rt::this_shard::frame_stats().stack_frames == 1);
                    auto root = child();
                    expect_violation();
                    return root;
                }
                return violate(pool, test);
            })
        .get();
    // Returning normally (even if the saved task would fail on destruction)
    // means the expected check was missed.
    std::_Exit(EXIT_FAILURE);
}
