#include "call_steps.hpp"

// Keep both entry points out of the caller's translation unit. Each iteration
// depends on the previous result, so a direct call measures a serial chain.
#if defined(_MSC_VER)
#define STEP_NOINLINE __declspec(noinline)
#elif defined(__GNUC__)
#define STEP_NOINLINE __attribute__((noinline))
#else
#define STEP_NOINLINE
#endif

namespace steps {
namespace rt = okonomiyaki::runtime;

STEP_NOINLINE std::size_t call(std::size_t input) noexcept {
    return input + 1;
}

STEP_NOINLINE rt::task<std::size_t> child(std::size_t input) {
    co_return input + 1;
}

STEP_NOINLINE rt::task<std::size_t> yielding_child(std::size_t input) {
    co_await rt::this_shard::yield();
    co_return input + 1;
}
} // namespace steps
