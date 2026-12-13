#include <okonomiyaki/memory/local_pool_resource.hpp>

#include "check.hpp"

#include <cstdint>
#include <cstring>
#include <stdexcept>
#include <vector>

using okonomiyaki::memory::local_pool_resource;

class counting_resource final : public std::pmr::memory_resource {
public:
    std::size_t live = 0;

private:
    void* do_allocate(std::size_t bytes, std::size_t alignment) override {
        auto* ptr = std::pmr::new_delete_resource()->allocate(bytes, alignment);
        ++live;
        return ptr;
    }
    void do_deallocate(void* ptr, std::size_t bytes, std::size_t alignment) override {
        --live;
        std::pmr::new_delete_resource()->deallocate(ptr, bytes, alignment);
    }
    bool do_is_equal(const std::pmr::memory_resource& other) const noexcept override {
        return this == &other;
    }
};

void check_small_blocks() {
    counting_resource upstream;
    local_pool_resource pool{&upstream};
    std::vector<unsigned char*> blocks;
    for (std::size_t size = 0; size <= pool.max_pooled_size; ++size) {
        auto* ptr = static_cast<unsigned char*>(pool.allocate(size));
        CHECK(reinterpret_cast<std::uintptr_t>(ptr) % alignof(std::max_align_t) == 0);
        std::memset(ptr, static_cast<unsigned char>(size), size);
        blocks.push_back(ptr);
    }
    CHECK(upstream.live > 1);
    CHECK(upstream.live < blocks.size());
    for (std::size_t size = 0; size < blocks.size(); ++size) {
        for (std::size_t i = 0; i < size; ++i) {
            CHECK(blocks[size][i] == static_cast<unsigned char>(size));
        }
        pool.deallocate(blocks[size], size);
        auto* recycled = pool.allocate(size);
        CHECK(recycled == blocks[size]);
        pool.deallocate(recycled, size);
    }
    pool.release();
    CHECK(upstream.live == 0);
    std::pmr::vector<int> values{&pool};
    values.assign(64, 42);
    CHECK(values.back() == 42);
    CHECK(upstream.live == 1);
}

void check_upstream() {
    counting_resource upstream;
    {
        local_pool_resource pool{&upstream};
        auto* large = pool.allocate(pool.max_pooled_size + 1);
        auto* aligned = pool.allocate(64, 128);
        CHECK(reinterpret_cast<std::uintptr_t>(aligned) % 128 == 0);
        CHECK(upstream.live == 2);
        pool.deallocate(large, pool.max_pooled_size + 1);
        pool.deallocate(aligned, 64, 128);
        CHECK(upstream.live == 0);
        pool.deallocate(pool.allocate(1, 1), 1, 1);
        CHECK(upstream.live == 1);
        CHECK(pool != upstream);
    }
    CHECK(upstream.live == 0);
    local_pool_resource exhausted{std::pmr::null_memory_resource()};
    expect_throw<std::bad_alloc>([&] { (void)exhausted.allocate(1); });
    expect_throw<std::invalid_argument>([] { local_pool_resource invalid{nullptr}; });
}

int main() {
    check_small_blocks();
    check_upstream();
}
