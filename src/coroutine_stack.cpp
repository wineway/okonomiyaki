#include <okonomiyaki/runtime/detail/worker.hpp>

#include <cerrno>
#include <cstdio>
#include <new>
#include <system_error>
#include <type_traits>

#include <sys/mman.h>
#include <sys/prctl.h>
#include <unistd.h>

namespace okonomiyaki::runtime::detail {

static_assert(sizeof(ready_node) == 3 * sizeof(void*));
static_assert(sizeof(std::coroutine_handle<>) == sizeof(void*));
static_assert(offsetof(ready_node, handle) == offsetof(coroutine_node_prefix, frame));
static_assert(offsetof(ready_node, parent) == offsetof(coroutine_node_prefix, parent));
static_assert(sizeof(coroutine_node_prefix) == offsetof(ready_node, next));
static_assert(offsetof(coroutine_stack_page, features) == 16);

#ifdef OKONOMIYAKI_ENABLE_COROUTINE_CALLERS
static_assert(std::is_standard_layout_v<task_node>);
static_assert(offsetof(task_node, node) == 0);
static_assert(offsetof(task_node, callers) == OKONOMIYAKI_CALLERS_OFFSET);

void task_node::record_callers(void* factory_frame) noexcept {
    auto* stack = dispatcher.stack;
    if (!stack || !stack->current) {
        return;
    }

    // The caller of the factory is still live here. By await_suspend it
    // may have returned the lazy task and disappeared from the stack.
    const auto stop = reinterpret_cast<unsigned long>(dispatcher.actor_frame);
    auto fp = reinterpret_cast<unsigned long>(factory_frame);
    struct frame {
        unsigned long previous;
        unsigned long return_pc;
    };
    unsigned long depth = 0;
    for (;;) {
        frame current;
        if (fp >= stop || stop - fp < sizeof(current)) {
            callers.count = OKONOMIYAKI_CALLERS_MISSING;
            return;
        }
        __builtin_memcpy(&current, reinterpret_cast<void*>(fp), sizeof(current));
        if (current.previous == stop) {
            break; // The parent resume PC is already in the logical chain.
        }
        if (current.previous <= fp || current.previous > stop || current.previous % 16 ||
            !current.return_pc) {
            callers.count = OKONOMIYAKI_CALLERS_MISSING;
            return;
        }
        if (depth == OKONOMIYAKI_MAX_CALLERS) {
            callers.count = OKONOMIYAKI_CALLERS_TOO_DEEP;
            return;
        }
        callers.pcs[depth++] = current.return_pc - 1;
        fp = current.previous;
    }
    if (!depth) {
        return;
    }

    auto& owner = reinterpret_cast<task_node*>(stack->current)->callers.identity;
    if (!owner) {
        // Reserve generations in blocks, keeping the common path worker-local.
        constexpr unsigned long block = 1UL << 24;
        static std::atomic<unsigned long> next_block{block};
        if (dispatcher.next_identity % block == 0) {
            dispatcher.next_identity = next_block.fetch_add(block, std::memory_order_relaxed);
        }
        owner = dispatcher.next_identity++;
    }
    callers.creator = owner;
    callers.count = depth;
}
#endif

void dispatch_state::open_stack() {
    constexpr auto bytes = OKONOMIYAKI_STACK_PAGE_SIZE;
    auto* memory = mmap(nullptr, bytes, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    if (memory == MAP_FAILED) {
        throw std::system_error(errno, std::generic_category(), "mmap coroutine stack");
    }
    const auto tid = static_cast<unsigned>(gettid());
    auto* page = new (memory) coroutine_stack_page{OKONOMIYAKI_STACK_VERSION, tid, nullptr, 0};
#ifdef OKONOMIYAKI_ENABLE_COROUTINE_CALLERS
    page->features = OKONOMIYAKI_STACK_CALLERS;
#endif
    char name[64];
    std::snprintf(name, sizeof(name), OKONOMIYAKI_STACK_NAME "%u", tid);
    // Publish the name only after the header is complete.
    if (prctl(PR_SET_VMA, PR_SET_VMA_ANON_NAME, memory, bytes, name) != 0) {
        const int error = errno;
        munmap(memory, bytes);
        throw std::system_error(error, std::generic_category(), "PR_SET_VMA_ANON_NAME");
    }
    stack = page;
}

void dispatch_state::close_stack() noexcept {
    if (stack) {
        munmap(stack, OKONOMIYAKI_STACK_PAGE_SIZE);
        stack = nullptr;
    }
}

} // namespace okonomiyaki::runtime::detail
