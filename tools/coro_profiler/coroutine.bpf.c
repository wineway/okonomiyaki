#include <linux/bpf.h>
#include <linux/bpf_perf_event.h>

#include <bpf/bpf_helpers.h>

#include <okonomiyaki/runtime/detail/coroutine_stack.h>

#include "events.h"

const volatile __u64 pid_ns_dev;
const volatile __u64 pid_ns_ino;
const volatile __u32 target_pid;
const volatile __u32 with_native;
const volatile __u32 recording;

struct {
    __uint(type, BPF_MAP_TYPE_RINGBUF);
    __uint(max_entries, 1 << 22);
} samples SEC(".maps");

struct {
    __uint(type, BPF_MAP_TYPE_PERCPU_ARRAY);
    __uint(max_entries, 1);
    __type(key, __u32);
    __type(value, struct sample_counters);
} counters SEC(".maps");

// The handle points at the resume function slot in both GCC and Clang's
// x86-64 coroutine frames. A finished frame can already have a null slot.
static __always_inline int read_resume_pc(void* frame, __u64* pc) {
    return frame && !bpf_probe_read_user(pc, sizeof(*pc), frame);
}

// Capture registers and memory in the same interrupt as the coroutine chain.
// Keep the readable prefix if the worker's stack ends partway through the window.
static __always_inline void snapshot(struct bpf_perf_event_data* ctx,
                                     struct combined_sample* sample) {
    sample->regs[0] = ctx->regs.rax;
    sample->regs[1] = ctx->regs.rdx;
    sample->regs[2] = ctx->regs.rcx;
    sample->regs[3] = ctx->regs.rbx;
    sample->regs[4] = ctx->regs.rsi;
    sample->regs[5] = ctx->regs.rdi;
    sample->regs[6] = ctx->regs.rbp;
    sample->regs[7] = ctx->regs.rsp;
    sample->regs[8] = ctx->regs.r8;
    sample->regs[9] = ctx->regs.r9;
    sample->regs[10] = ctx->regs.r10;
    sample->regs[11] = ctx->regs.r11;
    sample->regs[12] = ctx->regs.r12;
    sample->regs[13] = ctx->regs.r13;
    sample->regs[14] = ctx->regs.r14;
    sample->regs[15] = ctx->regs.r15;

    // At a ret, unwind rules can still recover a popped register from
    // below RSP. Include the AMD64 red zone in the same bounded snapshot.
    const __u64 sp = ctx->regs.rsp - NATIVE_RED_ZONE;
    const __u32 first = 4096 - (sp & 4095);
    sample->size = 0;
    if (bpf_probe_read_user(sample->stack, first, (void*)sp))
        return;
    sample->size = first;
#pragma unroll
    for (int i = 0; i < NATIVE_STACK_BYTES / 4096 - 1; ++i) {
        __u32 offset = first + i * 4096;
        // Keep the variable destination bound explicit for the BPF verifier.
        barrier_var(offset);
        if (offset > NATIVE_STACK_BYTES - 4096)
            return;
        if (bpf_probe_read_user(sample->stack + offset, 4096, (void*)(sp + offset)))
            return;
        sample->size = offset + 4096;
    }
}

SEC("perf_event")
int sample_coroutine(struct bpf_perf_event_data* ctx) {
    const __u32 key = 0;
    struct sample_counters* stats = bpf_map_lookup_elem(&counters, &key);
    if (!stats)
        return 0;

    // gettid() and /proc use namespace-local IDs, unlike bpf_get_current_pid_tgid.
    struct bpf_pidns_info id;
    struct coroutine_stack_page page;
    const void* address = (void*)bpf_get_attach_cookie(ctx);
    if (bpf_get_ns_current_pid_tgid(pid_ns_dev, pid_ns_ino, &id, sizeof(id)) ||
        id.tgid != target_pid || bpf_probe_read_user(&page, sizeof(page), address) ||
        page.version != OKONOMIYAKI_STACK_VERSION || page.tid != id.pid) {
        ++stats->read_errors;
        return 0;
    }
    if (!page.current) {
        ++stats->idle;
        return 0;
    }

    // A complete 64-frame sample does not fit on the 512-byte BPF stack.
    struct coroutine_sample* sample;
    struct coroutine_callers* callers = 0;
    // Check each reservation once. Older verifiers lose the non-null
    // refinement when two record types merge before a second check.
    if (with_native && (page.features & OKONOMIYAKI_STACK_CALLERS)) {
        struct interleaved_sample* record = bpf_ringbuf_reserve(&samples, sizeof(*record), 0);
        if (!record)
            goto full;
        barrier_var(record); // Keep the offset computation after the null check.
        sample = &record->combined.logical;
        callers = record->callers;
    } else {
        sample = bpf_ringbuf_reserve(
            &samples, with_native ? sizeof(struct combined_sample) : sizeof(*sample), 0);
        if (!sample)
            goto full;
    }
    sample->ip = ctx->regs.rip;
    sample->tid = id.pid;
    if (recording) {
        sample->time = bpf_ktime_get_ns();
        sample->period = ctx->sample_period;
        sample->cpu = bpf_get_smp_processor_id();
        if (bpf_get_current_comm(sample->comm, sizeof(sample->comm)))
            sample->comm[0] = '\0';
    }
    struct ready_node* current = page.current;
#pragma unroll
    for (int i = 0; i < MAX_COROUTINE_DEPTH; ++i) {
        struct coroutine_node_prefix node;
        __u64 pc;
        if (bpf_probe_read_user(&node, sizeof(node), current) || !read_resume_pc(node.frame, &pc)) {
            ++stats->read_errors;
            bpf_ringbuf_discard(sample, 0);
            return 0;
        }
        if (!pc) {
            ++stats->no_resume;
            bpf_ringbuf_discard(sample, 0);
            return 0;
        }
        sample->pcs[i] = pc;
        if (callers && bpf_probe_read_user(&callers[i], sizeof(*callers),
                                           (const char*)current + OKONOMIYAKI_CALLERS_OFFSET))
            callers[i].count = OKONOMIYAKI_CALLERS_MISSING;
        current = node.parent;
        if (!current) {
            sample->depth = i + 1;
            goto complete;
        }
    }
    ++stats->too_deep;
    bpf_ringbuf_discard(sample, 0);
    return 0;

complete:
    if (with_native)
        snapshot(ctx, (struct combined_sample*)sample);
    bpf_ringbuf_submit(sample, 0);
    return 0;
full:
    ++stats->ring_full;
    return 0;
}

char LICENSE[] SEC("license") = "GPL";
