#include "perf_data.hpp"

#include <elfutils/libdwelf.h>
#include <fcntl.h>
#include <linux/perf_event.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <sys/sysmacros.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <iterator>
#include <limits>
#include <stdexcept>
#include <system_error>
#include <utility>

namespace {
// Linux tools/perf/Documentation/perf.data-file-format.txt. Use the original
// 64-byte perf_event_attr prefix so the file is independent of host headers.
struct section {
    __u64 offset;
    __u64 size;
};

constexpr __u64 attr_size = PERF_ATTR_SIZE_VER0 + sizeof(section);
struct file_header {
    char magic[8] = {'P', 'E', 'R', 'F', 'I', 'L', 'E', '2'};
    __u64 size = sizeof(file_header);
    __u64 entry_size = attr_size;
    section attrs{sizeof(file_header), attr_size};
    section data{sizeof(file_header) + attr_size, 0};
    section event_types{};
    __u64 features[4]{};
};
static_assert(sizeof(file_header) == 104);

// With sample_id_all, COMM and MMAP2 have the same timestamped trailer.
struct sample_id {
    __u32 pid, tid;
    __u64 time;
    __u32 cpu, reserved;
};

struct sample_prefix {
    perf_event_header header;
    __u64 ip;
    sample_id id;
    __u64 period;
    __u64 depth;
    __u64 context;
};
static_assert(sizeof(sample_prefix) == 64);

struct file_id {
    __u32 major, minor;
    __u64 inode, generation;
};

struct build_id {
    __u8 size;
    __u8 reserved[3];
    __u8 bytes[20];
};

struct mmap_prefix {
    perf_event_header header;
    __u32 pid, tid;
    __u64 start, length, offset;
    union {
        file_id file;
        build_id build;
    };
    __u32 protection, flags;
};
static_assert(sizeof(mmap_prefix) == 72);

// Prefer the actual mapped image, even when the pathname has been replaced.
// Access to map_files is optional. Retain the device/inode if unavailable.
void read_build_id(mmap_prefix& map) {
    // maps pads low addresses with zeroes. map_files always uses plain hex.
    char file[80];
    std::snprintf(file, sizeof(file), "/proc/%u/map_files/%llx-%llx", map.pid, map.start,
                  map.start + map.length);
    int fd = open(file, O_RDONLY | O_CLOEXEC | O_NONBLOCK | O_NOCTTY);
    if (fd == -1) {
        return;
    }
    struct stat st{};
    if (!fstat(fd, &st) && S_ISREG(st.st_mode) && st.st_ino == map.file.inode &&
        st.st_dev == makedev(map.file.major, map.file.minor)) {
        if (auto* elf = elf_begin(fd, ELF_C_READ, nullptr)) {
            const void* data = nullptr;
            const auto size = dwelf_elf_gnu_build_id(elf, &data);
            if (size > 0 && static_cast<std::size_t>(size) <= sizeof(map.build.bytes)) {
                map.header.misc |= PERF_RECORD_MISC_MMAP_BUILD_ID;
                map.build = {};
                map.build.size = static_cast<__u8>(size);
                std::memcpy(map.build.bytes, data, static_cast<std::size_t>(size));
            }
            elf_end(elf);
        }
    }
    close(fd);
}

// A perf userspace record. Periodic round boundaries let perf release sorted
// events during a long replay, and give an empty recording a valid data section.
constexpr perf_event_header finished_round{68, 0, sizeof(perf_event_header)};

perf_event_header header(__u32 type, std::size_t bytes) {
    if (bytes > std::numeric_limits<__u16>::max()) {
        throw std::runtime_error("perf record too large");
    }
    return {type, PERF_RECORD_MISC_USER, static_cast<__u16>(bytes)};
}

[[noreturn]] void io_error(const char* operation, int error = errno) {
    throw std::system_error(error, std::generic_category(), operation);
}

// Do not follow or replace non-regular files, including symlinks.
bool output_exists(const std::string& path) {
    struct stat st{};
    if (lstat(path.c_str(), &st) == 0) {
        if (!S_ISREG(st.st_mode)) {
            throw std::runtime_error("expected a regular output file: " + path);
        }
        return true;
    }
    if (errno != ENOENT) {
        io_error("stat recording");
    }
    return false;
}
} // namespace

perf_data::perf_data(std::string path, int pid, int freq)
    : path_(std::move(path)), temporary_(path_ + ".tmp.XXXXXX"), pid_(static_cast<__u32>(pid)),
      freq_(static_cast<__u64>(freq)) {
    // Catch a blocked backup before starting a potentially long capture.
    // Recheck both paths when publishing in case they have changed.
    if (output_exists(path_)) {
        output_exists(path_ + ".old");
    }
    elf_version(EV_CURRENT);
    // Stream to a private file next to the destination. Publish it only once
    // the data section length is known and all buffered writes have succeeded.
    int fd = mkostemp(temporary_.data(), O_CLOEXEC);
    if (fd == -1) {
        io_error("create recording");
    }
    file_ = fdopen(fd, "wb");
    if (!file_ || fseeko(file_, static_cast<off_t>(file_header{}.data.offset), SEEK_SET)) {
        const int error = errno;
        if (file_) {
            std::fclose(file_);
        } else {
            close(fd);
        }
        unlink(temporary_.c_str());
        io_error("open recording", error);
    }
}

perf_data::~perf_data() {
    if (file_) {
        std::fclose(file_);
    }
    if (!temporary_.empty()) {
        unlink(temporary_.c_str());
    }
}

void perf_data::write(const void* data, std::size_t size) {
    if (std::fwrite(data, 1, size, file_) != size) {
        io_error("write recording");
    }
}

void perf_data::read_maps(__u64 time) {
    const auto proc = "/proc/" + std::to_string(pid_);
    std::ifstream input(proc + "/maps");
    if (!input) {
        return; // The target can exit before the final ring drain.
    }
    std::map<__u64, mapping> current;
    std::string line;
    while (std::getline(input, line)) {
        __u64 start, end, offset, inode;
        __u32 device_major, device_minor;
        char permissions[5];
        int pos = -1;
        // Executable mappings only. Keep the full pathname, including spaces.
        std::sscanf(line.c_str(), "%llx-%llx %4s %llx %x:%x %llu %n", &start, &end, permissions,
                    &offset, &device_major, &device_minor, &inode, &pos);
        if (pos < 0 || permissions[2] != 'x' || static_cast<std::size_t>(pos) >= line.size() ||
            start >= end) {
            continue;
        }
        auto& entry = current[start];
        entry = {end,          offset,       inode,
                 device_major, device_minor, line.substr(static_cast<std::size_t>(pos))};
        auto previous = maps_.find(start);
        if (previous != maps_.end() && previous->second == entry) {
            continue;
        }
        auto path = entry.path;
        path.resize((path.size() + 8) & ~std::size_t{7}, '\0');
        const auto bytes = sizeof(mmap_prefix) + path.size() + sizeof(sample_id);
        mmap_prefix map{};
        map.header = header(PERF_RECORD_MMAP2, bytes);
        map.pid = map.tid = pid_;
        map.start = start;
        map.length = end - start;
        map.offset = offset;
        map.protection = PROT_EXEC | (permissions[0] == 'r' ? PROT_READ : 0U) |
                         (permissions[1] == 'w' ? PROT_WRITE : 0U);
        map.flags = permissions[3] == 'p' ? MAP_PRIVATE : MAP_SHARED;
        map.file = {device_major, device_minor, inode, 0};
        if (inode) {
            read_build_id(map);
        }
        const sample_id id{pid_, pid_, time, 0, 0};
        write(&map, sizeof(map));
        write(path.data(), path.size());
        write(&id, sizeof(id));
    }
    if (input.bad()) {
        io_error("read executable mappings");
    }
    if (!current.empty()) {
        maps_.swap(current);
    }
}

void perf_data::refresh() {
    if (last_time_) {
        write(&finished_round, sizeof(finished_round));
    }
    read_maps(last_time_);
    retry_maps_ = true;
}

void perf_data::sample(const coroutine_sample& event, std::span<const __u64> stack) {
    if (stack.empty() || stack.size() > MAX_SAMPLE_DEPTH || stack.front() != event.ip) {
        throw std::runtime_error("invalid callchain");
    }
    // A newly dlopened image may already be running before the next scan.
    if (retry_maps_ && std::ranges::any_of(stack, [this](__u64 pc) {
            auto next = maps_.upper_bound(pc);
            return next == maps_.begin() || pc >= std::prev(next)->second.end;
        })) {
        read_maps(event.time);
        retry_maps_ = false;
    }
    const sample_id id{pid_, event.tid, event.time, event.cpu, 0};
    auto& last = names_[event.tid];
    std::string name(event.comm, strnlen(event.comm, sizeof(event.comm)));
    for (char& c : name) {
        if (static_cast<unsigned char>(c) < ' ') {
            c = ' ';
        }
    }
    if (name.empty()) {
        name = "[unknown]";
    }
    if (last != name) {
        struct comm_record {
            perf_event_header header;
            __u32 pid, tid;
            char comm[16];
            sample_id id;
        };
        comm_record comm{header(PERF_RECORD_COMM, sizeof(comm_record)), pid_, event.tid, {}, id};
        name.copy(comm.comm, sizeof(comm.comm) - 1);
        write(&comm, sizeof(comm));
        last = std::move(name);
    }

    // The user context marker is the first entry counted in the callchain.
    const auto bytes = sizeof(sample_prefix) + stack.size_bytes();
    const sample_prefix prefix{header(PERF_RECORD_SAMPLE, bytes),
                               event.ip,
                               id,
                               event.period,
                               stack.size() + 1,
                               PERF_CONTEXT_USER};
    write(&prefix, sizeof(prefix));
    write(stack.data(), stack.size_bytes());
    last_time_ = std::max(last_time_, event.time);
}

void perf_data::finish(const sample_counters& stats) {
    // Count only discarded samples. Idle workers are deliberately filtered,
    // and a failed native unwind still yields a usable logical callchain.
    const auto lost = stats.read_errors + stats.no_resume + stats.too_deep + stats.ring_full;
    if (lost) {
        struct lost_record {
            perf_event_header header;
            __u64 lost;
            sample_id id;
        };
        const lost_record record{header(PERF_RECORD_LOST_SAMPLES, sizeof(lost_record)),
                                 lost,
                                 {pid_, pid_, last_time_, 0, 0}};
        write(&record, sizeof(record));
    }
    write(&finished_round, sizeof(finished_round));
    file_header head;
    const auto end = ftello(file_);
    if (end == -1 || fseeko(file_, 0, SEEK_SET)) {
        io_error("finalize recording");
    }
    head.data.size = static_cast<__u64>(end) - head.data.offset;
    perf_event_attr attr{};
    attr.size = PERF_ATTR_SIZE_VER0;
    attr.type = PERF_TYPE_SOFTWARE;
    attr.config = PERF_COUNT_SW_CPU_CLOCK;
    attr.sample_type = PERF_SAMPLE_IP | PERF_SAMPLE_TID | PERF_SAMPLE_TIME | PERF_SAMPLE_CPU |
                       PERF_SAMPLE_PERIOD | PERF_SAMPLE_CALLCHAIN;
    attr.freq = 1;
    attr.sample_freq = freq_;
    attr.exclude_kernel = 1;
    attr.exclude_hv = 1;
    attr.sample_id_all = 1;
    attr.mmap = 1;
    attr.mmap2 = 1;
    attr.build_id = 1;
    attr.comm = 1;
    const section ids{}; // Only one event, so no event-ID table is needed.
    write(&head, sizeof(head));
    write(&attr, attr.size);
    write(&ids, sizeof(ids));
    int result = std::fclose(file_);
    file_ = nullptr;
    if (result) {
        io_error("close recording");
    }
    if (output_exists(path_)) {
        auto backup = path_ + ".old";
        output_exists(backup);
        if (std::rename(path_.c_str(), backup.c_str())) {
            io_error("back up previous recording");
        }
    }
    if (std::rename(temporary_.c_str(), path_.c_str())) {
        io_error("publish recording");
    }
    temporary_.clear();
}

void perf_script(const std::string& path, bool demangle, bool nanoseconds) {
    // Some perf versions silently read a truncated final event. Reject a
    // missing data section before producing any output.
    struct stat st{};
    if (stat(path.c_str(), &st) != 0) {
        io_error("stat recording");
    }
    if (!S_ISREG(st.st_mode)) {
        throw std::runtime_error("expected a regular input file: " + path);
    }
    std::ifstream input(path, std::ios::binary);
    if (!input) {
        io_error("open recording");
    }
    const auto size = static_cast<__u64>(st.st_size);
    file_header head;
    if (!input.read(reinterpret_cast<char*>(&head), sizeof(head)) ||
        std::memcmp(head.magic, "PERFILE2", 8) || head.size != sizeof(head) ||
        head.data.offset < head.size || head.data.offset > size || !head.data.size ||
        head.data.size > size - head.data.offset) {
        throw std::runtime_error("invalid or truncated perf.data: " + path);
    }
    input.close();
    // Use the real perf decoder and symbol resolver, without invoking a shell.
    // Its default depth limit can truncate even a valid 64-coroutine chain.
    const std::string limit = std::to_string(MAX_SAMPLE_DEPTH + 1);
    execlp("perf", "perf", "script", "--no-inline", "--max-stack", limit.c_str(),
           demangle ? "--demangle" : "--no-demangle", nanoseconds ? "--ns" : "--no-ns", "-F",
           "comm,pid,tid,cpu,time,period,event,ip,sym,symoff,dso", "-i", path.c_str(),
           static_cast<char*>(nullptr));
    io_error("execute 'perf script' (install Linux perf and check PATH)");
}
