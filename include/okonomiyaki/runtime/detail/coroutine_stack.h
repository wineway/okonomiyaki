#pragma once

// Linux x86-64 sampling ABI shared by the runtime and the BPF program.
#define OKONOMIYAKI_STACK_NAME "okonomiyaki.coro.v1."
#define OKONOMIYAKI_STACK_VERSION 1
#define OKONOMIYAKI_STACK_PAGE_SIZE 4096
#define OKONOMIYAKI_STACK_CALLERS 1
#define OKONOMIYAKI_CALLERS_OFFSET 24
#define OKONOMIYAKI_MAX_CALLERS 8
#define OKONOMIYAKI_CALLERS_TOO_DEEP (OKONOMIYAKI_MAX_CALLERS + 1)
#define OKONOMIYAKI_CALLERS_MISSING (OKONOMIYAKI_MAX_CALLERS + 2)

#ifdef __cplusplus
namespace okonomiyaki::runtime::detail {
#endif

struct coroutine_stack_page {
    unsigned int version;
    unsigned int tid;
    struct ready_node* current;
    // The original v1 page is zero-filled beyond current.
    unsigned long features;
};

// Only the first two words are sampled. Queue links can change on another CPU.
struct coroutine_node_prefix {
    void* frame;
    struct ready_node* parent;
};

// Present only after a task's ready_node when STACK_CALLERS is set. A
// generation distinguishes the actual creator from a reused frame address.
struct coroutine_callers {
    unsigned long identity;
    unsigned long creator;
    unsigned long count;
    unsigned long pcs[OKONOMIYAKI_MAX_CALLERS]; // Innermost first.
};

#ifdef __cplusplus
} // namespace okonomiyaki::runtime::detail
#endif
