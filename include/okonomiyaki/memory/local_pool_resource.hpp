#pragma once

#include <okonomiyaki/memory/detail/size_class.hpp>

#include <array>
#include <bit>
#include <cstddef>
#include <memory_resource>
#include <new>

namespace okonomiyaki::memory {

// Single-owner resource. The upstream resource must outlive this pool.
class local_pool_resource final : public std::pmr::memory_resource {
public:
    static constexpr std::size_t max_pooled_size = 1024;

    explicit local_pool_resource(
        std::pmr::memory_resource* upstream = std::pmr::get_default_resource());
    ~local_pool_resource() override;

    local_pool_resource(const local_pool_resource&) = delete;
    local_pool_resource& operator=(const local_pool_resource&) = delete;

    // Call only after all clients have returned their allocations.
    void release() noexcept;
    [[nodiscard]] std::size_t upstream_allocations() const noexcept {
        return upstream_allocations_;
    }

private:
    struct free_block {
        free_block* next;
    };
    struct chunk;
    static constexpr std::size_t min_block_size = detail::min_block_size;
    static_assert(min_block_size >= sizeof(free_block));
    static constexpr auto bin_count = std::bit_width(max_pooled_size / min_block_size);

    static constexpr bool pooled(std::size_t bytes, std::size_t alignment) noexcept {
        return bytes <= max_pooled_size && alignment <= min_block_size;
    }

    static constexpr std::size_t bin_index(std::size_t bytes) noexcept {
        static_assert(max_pooled_size < detail::size_classes.size());
        return detail::size_classes[bytes];
    }

    void* allocate_slow(std::size_t bytes, std::size_t alignment);
    void* do_allocate(std::size_t bytes, std::size_t alignment) override {
        if (pooled(bytes, alignment)) {
            auto*& head = bins_[bin_index(bytes)];
            if (head) {
                auto* block = head;
                head = block->next;
                return block;
            }
        }
        return allocate_slow(bytes, alignment);
    }
    void do_deallocate(void* ptr, std::size_t bytes, std::size_t alignment) noexcept override {
        if (!pooled(bytes, alignment)) {
            upstream_->deallocate(ptr, bytes, alignment);
            return;
        }
        auto*& head = bins_[bin_index(bytes)];
        head = ::new (ptr) free_block{head};
    }
    bool do_is_equal(const std::pmr::memory_resource& other) const noexcept override;

    std::pmr::memory_resource* upstream_;
    std::array<free_block*, bin_count> bins_{};
    chunk* chunks_ = nullptr;
    std::size_t remaining_ = 0;
    std::size_t upstream_allocations_ = 0;
};

} // namespace okonomiyaki::memory
