#include <okonomiyaki/runtime/scheduler.hpp>

#include "check.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <cstdlib>
#include <new>
#include <vector>

namespace rt = okonomiyaki::runtime;

namespace {
// Interpose only in this executable. Observe both regular and over-aligned
// operator new, including calls from the standard PMR new/delete resource.
std::atomic<bool> measuring{};
std::atomic<std::size_t> worker_allocations{};

void* allocate(std::size_t size, std::size_t alignment = 0) {
    if (measuring.load(std::memory_order_relaxed) && rt::detail::on_worker()) {
        ++worker_allocations;
    }
    void* ptr = nullptr;
    size = std::max<std::size_t>(1, size);
    if (!alignment) {
        ptr = std::malloc(size);
    } else if (posix_memalign(&ptr, std::max(alignment, sizeof(void*)), size) != 0) {
        throw std::bad_alloc();
    }
    if (!ptr) {
        throw std::bad_alloc();
    }
    return ptr;
}
} // namespace

void* operator new(std::size_t size) {
    return allocate(size);
}
void* operator new[](std::size_t size) {
    return allocate(size);
}
void* operator new(std::size_t size, std::align_val_t a) {
    return allocate(size, static_cast<std::size_t>(a));
}
void* operator new[](std::size_t size, std::align_val_t a) {
    return allocate(size, static_cast<std::size_t>(a));
}
void operator delete(void* ptr) noexcept {
    std::free(ptr);
}
void operator delete[](void* ptr) noexcept {
    std::free(ptr);
}
void operator delete(void* ptr, std::size_t) noexcept {
    std::free(ptr);
}
void operator delete[](void* ptr, std::size_t) noexcept {
    std::free(ptr);
}
void operator delete(void* ptr, std::align_val_t) noexcept {
    std::free(ptr);
}
void operator delete[](void* ptr, std::align_val_t) noexcept {
    std::free(ptr);
}
void operator delete(void* ptr, std::size_t, std::align_val_t) noexcept {
    std::free(ptr);
}
void operator delete[](void* ptr, std::size_t, std::align_val_t) noexcept {
    std::free(ptr);
}

rt::task<int> answer() {
    co_await rt::this_shard::yield();
    co_return 42;
}

void check_burst() {
    auto* arena = rt::this_shard::resource();
    std::array<void*, 2048> blocks;
    for (int pass = 0; pass < 2; ++pass) {
        for (auto& block : blocks) {
            block = arena->allocate(768, 64);
        }
        // An odd stride visits every block and scatters returns across pages.
        for (std::size_t i = 0; i < blocks.size(); ++i) {
            arena->deallocate(blocks[i * 617 % blocks.size()], 768, 64);
        }
    }
}

void check_workers(bool cached, std::size_t stack_bytes) {
    rt::scheduler_options options;
    options.pool_future_states = options.pool_remote_tasks = cached;
    options.frames_per_size = cached ? 64 : 0;
    options.frame_stack_bytes = stack_bytes;
    rt::scheduler scheduler{2, options};
    worker_allocations = 0;
    measuring = true;
    scheduler
        .submit(0,
                [&]() -> rt::task<> {
                    check_burst();
                    using mode = rt::frame_stack_mode;
                    CHECK(co_await scheduler.submit<mode::enabled>(0, answer) == 42);
                    CHECK(co_await scheduler.submit<mode::disabled>(1, answer) == 42);
                    auto remote = [&] {
                        return scheduler.submit(1, answer);
                    };
                    auto double_value = [](int x) {
                        return x * 2;
                    };
                    CHECK(co_await rt::fuse(remote).then(double_value) == 84);
                    CHECK(co_await rt::fuse(remote).then(double_value).as_task() == 84);
                    rt::spsc_queue<int> queue{1};
                    auto produce = [&]() -> rt::task<> {
                        for (int i = 0; i < 64; ++i) {
                            CHECK(co_await queue.push(i));
                        }
                        queue.close();
                    };
                    auto consume = [&]() -> rt::task<> {
                        int i = 0;
                        while (auto item = co_await queue.pop()) {
                            CHECK(*item == i++);
                            int next = -1;
                            CHECK(co_await queue.pop(next));
                            CHECK(next == i++);
                        }
                        CHECK(i == 64);
                    };
                    co_await rt::when_all{consume(), produce()};
                    rt::spsc_queue<int, 8> ring;
                    auto read = [&]() -> rt::task<> {
                        auto chunk = co_await ring.peek_batch();
                        CHECK(chunk.size() == 8 && chunk.front() == 0 && chunk.back() == 7);
                        ring.consume(chunk.size());
                    };
                    auto write = [&]() -> rt::task<> {
                        for (int i = 0; i < 8; ++i) {
                            CHECK(co_await ring.push(i));
                        }
                    };
                    co_await rt::when_all{read(), write()};
                    CHECK(ring.empty());
                    auto [a, b] = co_await rt::when_all{answer(), answer()};
                    CHECK(a == 42 && b == 42);
                    std::pmr::vector<rt::task<int>> children{rt::this_shard::resource()};
                    for (int i = 0; i < 128; ++i) {
                        children.push_back(answer());
                    }
                    auto values = co_await rt::when_all{std::move(children)};
                    CHECK(values.size() == 128 && values.back() == 42);
                    std::array<rt::future<int>, 256> pending;
                    for (int round = 0; round < 128; ++round) {
                        auto* arena = rt::this_shard::resource();
                        auto* small = arena->allocate(384, 128);
                        auto* large = arena->allocate(24576, 4096);
                        arena->deallocate(large, 24576, 4096);
                        arena->deallocate(small, 384, 128);
                        for (std::size_t i = 0; i < pending.size(); ++i) {
                            pending[i] = scheduler.submit(i % 2, answer);
                        }
                        if (round % 2) {
                            for (auto item : co_await rt::when_all{std::move(pending)}) {
                                CHECK(item == 42);
                            }
                        } else {
                            for (auto& result : pending) {
                                CHECK(co_await std::move(result) == 42);
                            }
                        }
                    }
                })
        .get();
    scheduler.shutdown();
    measuring = false;
    CHECK(worker_allocations == 0);
}

int main() {
    for (std::size_t bytes : {0U, 4096U}) {
        check_workers(true, bytes);
        check_workers(false, bytes);
    }
}
