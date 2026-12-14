#pragma once

#include "events.h"

#include <elfutils/libdwfl.h>

#include <cstdint>
#include <map>
#include <memory>
#include <vector>

// One sampled address space. Register and memory callbacks use only the
// current ring record, never the target's live (and already changed) stack.
class native_stack {
public:
    explicit native_stack(int pid);
    native_stack(const native_stack&) = delete;
    native_stack& operator=(const native_stack&) = delete;
    void refresh();
    void append_callers(const combined_sample& sample, std::vector<__u64>& stack);

    std::uint64_t joined = 0;
    std::uint64_t missed = 0;
    std::uint64_t too_deep = 0;

private:
    __u64 resume_end(__u64 resume);

    int pid_;
    const combined_sample* sample_ = nullptr;
    std::unique_ptr<Dwfl, decltype(&dwfl_end)> session_;
    bool attached_ = false;
    bool can_refresh_ = false;
    std::map<Dwfl_Module*, std::map<__u64, __u64>> ends_;
};
