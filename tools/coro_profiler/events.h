#pragma once

#include <linux/types.h>
#include <okonomiyaki/runtime/detail/coroutine_stack.h>

#ifdef __cplusplus
using okonomiyaki::runtime::detail::coroutine_callers;
#endif

#define MAX_COROUTINE_DEPTH 64
#define MAX_NATIVE_DEPTH 64
#define MAX_SAMPLE_DEPTH                                                                           \
    (MAX_COROUTINE_DEPTH + (MAX_COROUTINE_DEPTH - 1) * OKONOMIYAKI_MAX_CALLERS + MAX_NATIVE_DEPTH)
#define NATIVE_STACK_BYTES (16 * 1024)
#define NATIVE_RED_ZONE 128

struct coroutine_sample {
    __u64 ip;
    __u64 time;
    __u64 period;
    __u32 tid;
    __u32 cpu;
    char comm[16];
    __u64 depth;
    __u64 pcs[MAX_COROUTINE_DEPTH]; // Innermost first.
};

// Only the combined mode reserves this larger record. No raw stack data or
// general purpose registers leave the profiler.
struct combined_sample {
    struct coroutine_sample logical;
    __u64 regs[16]; // AMD64 DWARF register order, RIP is logical.ip.
    __u64 size;
    unsigned char stack[NATIVE_STACK_BYTES];
};

// Workers without creation traces keep the original ring record size.
struct interleaved_sample {
    struct combined_sample combined;
    struct coroutine_callers callers[MAX_COROUTINE_DEPTH];
};

struct sample_counters {
    __u64 idle;
    __u64 read_errors;
    __u64 no_resume;
    __u64 too_deep;
    __u64 ring_full;
};
