#pragma once

#include <array>
#include <bit>
#include <cstddef>

namespace okonomiyaki::memory::detail {

inline constexpr std::size_t min_block_size = alignof(std::max_align_t);
static_assert(std::has_single_bit(min_block_size));

// All pools share this read-only lookup, including the entry for zero.
// Index by byte size directly to avoid rounding dynamic requests on both
// allocation and release. Callers check their respective upper bounds.
inline constexpr auto size_classes = [] {
    std::array<unsigned char, 2048 + 1> table{};
    for (std::size_t i = 1; i < table.size(); ++i) {
        table[i] = static_cast<unsigned char>(std::bit_width((i - 1) / min_block_size));
    }
    return table;
}();

} // namespace okonomiyaki::memory::detail
