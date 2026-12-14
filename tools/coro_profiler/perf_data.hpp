#pragma once

#include "events.h"

#include <cstdio>
#include <map>
#include <span>
#include <string>

// A single cpu-clock:u event with pre-unwound user callchains. Only the
// addresses and perf metadata are persisted, never the worker's stack memory.
class perf_data {
public:
    perf_data(std::string path, int pid, int freq);
    perf_data(const perf_data&) = delete;
    perf_data& operator=(const perf_data&) = delete;
    ~perf_data();

    void refresh();
    void sample(const coroutine_sample& event, std::span<const __u64> stack);
    void finish(const sample_counters& stats);

private:
    struct mapping {
        __u64 end;
        __u64 offset;
        __u64 inode;
        __u32 major;
        __u32 minor;
        std::string path;
        bool operator==(const mapping&) const = default;
    };

    void read_maps(__u64 time);
    void write(const void* data, std::size_t size);

    std::string path_;
    std::string temporary_;
    std::FILE* file_ = nullptr;
    __u32 pid_;
    __u64 freq_;
    __u64 last_time_ = 0;
    bool retry_maps_ = false;
    std::map<__u64, mapping> maps_;
    std::map<__u32, std::string> names_;
};

[[noreturn]] void perf_script(const std::string& path, bool demangle, bool nanoseconds);
