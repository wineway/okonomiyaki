#include <okonomiyaki/memory/local_pool_resource.hpp>

#include <new>
#include <stdexcept>

namespace okonomiyaki::memory {

struct local_pool_resource::chunk {
    chunk* next;
    alignas(std::max_align_t) std::byte data[16 * 1024];
};

local_pool_resource::local_pool_resource(std::pmr::memory_resource* upstream)
    : upstream_(upstream) {
    if (!upstream_) {
        throw std::invalid_argument("local_pool_resource requires an upstream resource");
    }
}

local_pool_resource::~local_pool_resource() {
    release();
}

void local_pool_resource::release() noexcept {
    bins_.fill(nullptr);
    remaining_ = 0;
    while (chunks_) {
        auto* current = chunks_;
        chunks_ = current->next;
        upstream_->deallocate(current, sizeof(chunk), alignof(chunk));
    }
}

void* local_pool_resource::allocate_slow(std::size_t bytes, std::size_t alignment) {
    if (!pooled(bytes, alignment)) {
        auto* block = upstream_->allocate(bytes, alignment);
        ++upstream_allocations_;
        return block;
    }

    const auto index = bin_index(bytes);
    // All bins share the same bump cursor until a block is recycled.
    const auto size = min_block_size << index;
    if (remaining_ < size) {
        auto* fresh = ::new (upstream_->allocate(sizeof(chunk), alignof(chunk))) chunk;
        ++upstream_allocations_;
        fresh->next = chunks_;
        chunks_ = fresh;
        remaining_ = sizeof(chunk::data);
    }
    remaining_ -= size;
    return chunks_->data + remaining_;
}

bool local_pool_resource::do_is_equal(const std::pmr::memory_resource& other) const noexcept {
    return this == &other;
}

} // namespace okonomiyaki::memory
