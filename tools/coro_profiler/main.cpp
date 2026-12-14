#include <okonomiyaki/runtime/detail/coroutine_stack.h>

#include "events.h"
#include "native_stack.hpp"
#include "perf_data.hpp"
#include <coroutine.skel.h>

#include <bpf/bpf.h>
#include <linux/perf_event.h>
#include <poll.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <charconv>
#include <chrono>
#include <csignal>
#include <cstdio>
#include <exception>
#include <fstream>
#include <iostream>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <system_error>
#include <vector>

namespace {
using namespace std::chrono_literals;
using clock_type = std::chrono::steady_clock;
volatile std::sig_atomic_t stopping = 0;

enum class command { folded, record, script };

struct options {
    command action = command::folded;
    std::string file = "perf.data";
    int pid = 0;
    int freq = 99;
    int duration = 0;
    bool with_native = true;
    bool demangle = true;
    bool nanoseconds = false;
    bool help = false;
};

bool positive(std::string_view text, int& result) {
    const auto end = text.data() + text.size();
    const auto [ptr, ec] = std::from_chars(text.data(), end, result);
    return ec == std::errc{} && ptr == end && result > 0;
}

bool parse_options(int argc, char** argv, options& args) {
    int i = 1;
    if (argc > 1 && std::string_view(argv[1]) == "record") {
        args.action = command::record;
        ++i;
    } else if (argc > 1 && std::string_view(argv[1]) == "script") {
        args.action = command::script;
        ++i;
    }
    for (; i < argc; ++i) {
        const std::string_view option = argv[i];
        if (option == "--help" || option == "-h") {
            args.help = true;
            return true;
        }
        if ((args.action == command::record && (option == "-o" || option == "--output")) ||
            (args.action == command::script && (option == "-i" || option == "--input"))) {
            if (++i == argc || !*argv[i] || std::string_view(argv[i]) == "-") {
                return false;
            }
            args.file = argv[i];
            continue;
        }
        if (args.action == command::script) {
            if (option == "--no-demangle") {
                args.demangle = false;
            } else if (option == "--ns") {
                args.nanoseconds = true;
            } else {
                return false;
            }
            continue;
        }
        if (option == "--coroutine-only") {
            args.with_native = false;
            continue;
        }
        int value;
        if (++i == argc || !positive(argv[i], value)) {
            return false;
        }
        if (option == "--pid" || option == "-p") {
            args.pid = value;
        } else if (option == "--freq" || option == "-F") {
            args.freq = value;
        } else if (option == "--duration") {
            args.duration = value;
        } else {
            return false;
        }
    }
    return args.action == command::script || args.pid != 0;
}

[[noreturn]] void fail(const char* operation, int error = errno) {
    throw std::system_error(error, std::generic_category(), operation);
}

struct worker {
    unsigned long address;
    ino_t inode;
    bool operator==(const worker&) const = default;
};

// A pidfd stays bound to this process through exit, even before it is reaped.
class target {
    std::string path_;
    int fd_;

public:
    explicit target(int pid)
        : path_("/proc/" + std::to_string(pid)),
          fd_(static_cast<int>(syscall(SYS_pidfd_open, pid, 0))) {
        if (fd_ < 0) {
            fail("pidfd_open");
        }
    }
    ~target() { close(fd_); }
    target(const target&) = delete;
    target& operator=(const target&) = delete;

    bool exited() const {
        pollfd event{fd_, POLLIN, 0};
        int result = poll(&event, 1, 0);
        if (result < 0 && errno != EINTR) {
            fail("poll pidfd");
        }
        return result > 0;
    }

    std::map<int, worker> discover() const {
        std::map<int, worker> found;
        std::ifstream maps(path_ + "/maps");
        if (!maps && !exited()) {
            fail("open target maps");
        }
        std::string line;
        while (std::getline(maps, line)) {
            if (!line.ends_with(']') || !line.contains("[anon:" OKONOMIYAKI_STACK_NAME)) {
                continue;
            }
            unsigned long start, end;
            int offset = -1;
            std::sscanf(line.c_str(),
                        "%lx-%lx rw-p 00000000 00:00 0 [anon:" OKONOMIYAKI_STACK_NAME "%n", &start,
                        &end, &offset);
            if (offset < 0 || end - start != OKONOMIYAKI_STACK_PAGE_SIZE) {
                continue;
            }
            auto suffix = std::string_view(line).substr(static_cast<std::size_t>(offset));
            suffix.remove_suffix(1); // Closing bracket.
            int tid;
            if (!positive(suffix, tid)) {
                continue;
            }
            // Check membership before attaching. The proc inode also changes
            // when a new worker reuses both a TID and its virtual address.
            struct stat task{};
            if (stat((path_ + "/task/" + std::to_string(tid)).c_str(), &task) == 0) {
                found.emplace(tid, worker{start, task.st_ino});
            } else if (errno != ENOENT && errno != ESRCH) {
                fail("stat worker");
            }
        }
        if (maps.bad() && !exited()) {
            fail("read target maps");
        }
        return found;
    }
};

using link_ptr = std::unique_ptr<bpf_link, decltype(&bpf_link__destroy)>;

struct attachment {
    worker identity;
    link_ptr link;
};

link_ptr attach(bpf_program* program, int tid, unsigned long address, int freq) {
    perf_event_attr attr{};
    attr.type = PERF_TYPE_SOFTWARE;
    attr.size = sizeof(attr);
    attr.config = PERF_COUNT_SW_CPU_CLOCK;
    attr.freq = 1;
    attr.sample_freq = static_cast<__u64>(freq);
    attr.sample_type = PERF_SAMPLE_IP;
    attr.disabled = 1;
    attr.exclude_kernel = 1;
    attr.exclude_hv = 1;
    int fd =
        static_cast<int>(syscall(SYS_perf_event_open, &attr, tid, -1, -1, PERF_FLAG_FD_CLOEXEC));
    if (fd < 0) {
        if (errno == ESRCH) {
            return {nullptr, bpf_link__destroy};
        }
        fail("perf_event_open");
    }
    bpf_perf_event_opts opts{};
    opts.sz = sizeof(opts);
    opts.bpf_cookie = address;
    // libbpf enables the event and takes ownership of fd only on success.
    link_ptr link{bpf_program__attach_perf_event_opts(program, fd, &opts), bpf_link__destroy};
    if (!link) {
        const int error = errno;
        close(fd);
        if (error != ESRCH && error != ENOENT) {
            fail("attach perf event", error);
        }
    }
    return link;
}

struct collector {
    std::map<std::vector<__u64>, __u64> counts;
    std::vector<__u64> stack;
    std::optional<native_stack> native;
    std::optional<perf_data> recording;
    std::exception_ptr error;
    __u64 total = 0;
    bool has_callers = false;
    __u64 callers_joined = 0;
    __u64 callers_missed = 0;
    __u64 callers_too_deep = 0;

    void append_creation(const coroutine_callers& parent, const coroutine_callers& child) {
        if (!child.count) {
            return;
        }
        // Tasks can be moved, submitted as independent roots or consumed by
        // a different coroutine. A saved segment belongs only to its creator.
        if (child.count == OKONOMIYAKI_CALLERS_TOO_DEEP) {
            ++callers_too_deep;
        } else if (!child.creator || child.creator != parent.identity ||
                   child.count > OKONOMIYAKI_MAX_CALLERS) {
            ++callers_missed;
        } else {
            ++callers_joined;
            for (auto i = child.count; i; --i) {
                stack.push_back(child.pcs[i - 1]);
            }
        }
    }
};

int collect(void* context, void* data, std::size_t size) noexcept {
    auto& out = *static_cast<collector*>(context);
    const auto* extended = out.native && size == sizeof(interleaved_sample)
                               ? static_cast<const interleaved_sample*>(data)
                               : nullptr;
    if (!extended && size != (out.native ? sizeof(combined_sample) : sizeof(coroutine_sample))) {
        return -EINVAL;
    }
    const auto& event = *static_cast<const coroutine_sample*>(data);
    if (!event.depth || event.depth > MAX_COROUTINE_DEPTH) {
        return -EINVAL;
    }
    try {
        auto& stack = out.stack;
        stack.clear();
        stack.reserve(event.depth + 1);
        const auto* combined = out.native ? static_cast<const combined_sample*>(data) : nullptr;
        out.has_callers |= extended != nullptr;
        for (auto i = event.depth; i; --i) {
            stack.push_back(event.pcs[i - 1]);
            if (extended && i > 1) {
                out.append_creation(extended->callers[i - 1], extended->callers[i - 2]);
            }
        }
        if (combined) {
            if (combined->size > sizeof(combined->stack)) {
                return -EINVAL;
            }
            out.native->append_callers(*combined, stack);
        }
        stack.push_back(event.ip);
        if (out.recording) {
            // PERF_SAMPLE_CALLCHAIN runs from the interrupted IP to the root.
            std::ranges::reverse(stack);
            out.recording->sample(event, stack);
        } else {
            ++out.counts[std::move(stack)];
        }
        ++out.total;
        return 0;
    } catch (...) {
        out.error = std::current_exception();
        return -EIO;
    }
}

sample_counters read_counters(bpf_map* map) {
    int cpus = libbpf_num_possible_cpus();
    if (cpus < 0) {
        fail("enumerate CPUs", -cpus);
    }
    std::vector<sample_counters> values(static_cast<std::size_t>(cpus));
    const __u32 key = 0;
    if (bpf_map_lookup_elem(bpf_map__fd(map), &key, values.data()) != 0) {
        fail("read sample counters");
    }
    sample_counters total{};
    for (const auto& cpu : values) {
        total.idle += cpu.idle;
        total.read_errors += cpu.read_errors;
        total.no_resume += cpu.no_resume;
        total.too_deep += cpu.too_deep;
        total.ring_full += cpu.ring_full;
    }
    return total;
}

void profile(const options& args) {
    target process(args.pid);
    struct stat ns{};
    if (stat("/proc/self/ns/pid", &ns) != 0) {
        fail("stat PID namespace");
    }
    std::unique_ptr<coroutine_bpf, decltype(&coroutine_bpf__destroy)> bpf{coroutine_bpf__open(),
                                                                          coroutine_bpf__destroy};
    if (!bpf) {
        fail("open BPF object");
    }
    bpf->rodata->pid_ns_dev = ns.st_dev;
    bpf->rodata->pid_ns_ino = ns.st_ino;
    bpf->rodata->target_pid = static_cast<__u32>(args.pid);
    bpf->rodata->with_native = args.with_native;
    bpf->rodata->recording = args.action == command::record;
    if (int error = coroutine_bpf__load(bpf.get())) {
        fail("load BPF program", -error);
    }
    collector out;
    if (args.action == command::record) {
        out.recording.emplace(args.file, args.pid, args.freq);
    }
    if (args.with_native) {
        out.native.emplace(args.pid);
    }
    std::unique_ptr<ring_buffer, decltype(&ring_buffer__free)> ring{
        ring_buffer__new(bpf_map__fd(bpf->maps.samples), collect, &out, nullptr),
        ring_buffer__free};
    if (!ring) {
        fail("open ring buffer");
    }

    std::map<int, attachment> active;
    auto scan = clock_type::now();
    const auto end =
        args.duration ? scan + std::chrono::seconds(args.duration) : clock_type::time_point::max();
    while (!stopping && !process.exited() && clock_type::now() < end) {
        if (clock_type::now() >= scan) {
            auto workers = process.discover();
            if (out.recording) {
                out.recording->refresh();
            }
            if (out.native && !workers.empty()) {
                out.native->refresh();
            }
            std::erase_if(active, [&](const auto& entry) {
                auto it = workers.find(entry.first);
                return it == workers.end() || it->second != entry.second.identity;
            });
            for (auto [tid, info] : workers) {
                if (!active.contains(tid)) {
                    auto link = attach(bpf->progs.sample_coroutine, tid, info.address, args.freq);
                    if (link) {
                        active.try_emplace(tid, info, std::move(link));
                        std::cerr << "Attached to worker " << tid << " at " << args.freq << " Hz\n";
                    }
                }
            }
            scan = clock_type::now() + 250ms;
        }
        const auto wait =
            std::chrono::ceil<std::chrono::milliseconds>(std::min(scan, end) - clock_type::now());
        const int result =
            ring_buffer__poll(ring.get(), static_cast<int>(std::max(0ms, wait).count()));
        if (out.error) {
            std::rethrow_exception(out.error);
        }
        if (result < 0 && result != -EINTR) {
            fail("poll ring buffer", -result);
        }
    }
    active.clear();
    if (int result = ring_buffer__consume(ring.get()); result < 0) {
        if (out.error) {
            std::rethrow_exception(out.error);
        }
        fail("drain ring buffer", -result);
    }
    const auto stats = read_counters(bpf->maps.counters);
    if (out.recording) {
        out.recording->finish(stats);
        std::cerr << "Recorded " << args.file << '\n';
    }
    for (const auto& [stack, count] : out.counts) {
        for (std::size_t i = 0; i < stack.size(); ++i) {
            std::cout << (i ? ";0x" : "0x") << std::hex << stack[i];
        }
        std::cout << ' ' << std::dec << count << '\n';
    }
    std::cerr << "samples=" << out.total << " idle=" << stats.idle
              << " read_errors=" << stats.read_errors << " no_resume=" << stats.no_resume
              << " too_deep=" << stats.too_deep << " ring_full=" << stats.ring_full;
    if (out.native) {
        std::cerr << " native_joined=" << out.native->joined
                  << " native_missed=" << out.native->missed
                  << " native_too_deep=" << out.native->too_deep;
    }
    if (out.has_callers) {
        std::cerr << " callers_joined=" << out.callers_joined
                  << " callers_missed=" << out.callers_missed
                  << " callers_too_deep=" << out.callers_too_deep;
    }
    std::cerr << '\n';
}
} // namespace

int main(int argc, char** argv) try {
    options args;
    if (!parse_options(argc, argv, args) || args.help) {
        std::cerr << "Usage: okonomiyaki_coro_profiler record -p PID [-F HZ] [--duration SECONDS] "
                     "[--coroutine-only] [-o FILE]\n"
                     "       okonomiyaki_coro_profiler script [-i FILE] [--no-demangle] [--ns]\n"
                     "       okonomiyaki_coro_profiler --pid PID [--freq HZ] [--duration SECONDS] "
                     "[--coroutine-only]\n"
                     "record writes perf.data (-o/--output) and backs up an existing file to "
                     "FILE.old.\n"
                     "  -p/--pid selects the process. -F/--freq defaults to 99 Hz.\n"
                     "  --coroutine-only keeps coroutine entries and the sampled IP.\n"
                     "script reads perf.data (-i/--input) using Linux perf.\n"
                     "  --ns shows nanoseconds. --no-demangle keeps raw symbol names.\n"
                     "Omit the command for folded addresses and sample counts.\n";
        return args.help ? 0 : 2;
    }
    if (args.action == command::script) {
        perf_script(args.file, args.demangle, args.nanoseconds);
    }
    std::signal(SIGINT, [](int) { stopping = 1; });
    std::signal(SIGTERM, [](int) { stopping = 1; });
    profile(args);
    return 0;
} catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
}
