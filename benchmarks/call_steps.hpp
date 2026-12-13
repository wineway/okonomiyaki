#pragma once

#include <okonomiyaki/runtime/task.hpp>

#include <cstddef>

namespace steps {
std::size_t call(std::size_t input) noexcept;
okonomiyaki::runtime::task<std::size_t> child(std::size_t input);
okonomiyaki::runtime::task<std::size_t> yielding_child(std::size_t input);
} // namespace steps
