#include <okonomiyaki/runtime/scheduler.hpp>

#include <cerrno>
#include <filesystem>
#include <string>
#include <system_error>

#ifdef __linux__
#include <linux/mempolicy.h>
#include <sched.h>
#include <sys/syscall.h>
#include <unistd.h>
#endif

namespace okonomiyaki::runtime::detail {

void apply_placement(const scheduler_options& options, std::size_t id) {
    if (options.cpus.empty() && options.numa_nodes.empty()) {
        return;
    }
#ifdef __linux__
    cpu_set_t allowed;
    if (sched_getaffinity(0, sizeof(allowed), &allowed) != 0) {
        throw std::system_error(errno, std::generic_category(), "sched_getaffinity");
    }

    cpu_set_t selected;
    CPU_ZERO(&selected);
    for (unsigned cpu = 0; cpu < CPU_SETSIZE; ++cpu) {
        if (!CPU_ISSET(cpu, &allowed) || (!options.cpus.empty() && options.cpus[id] != cpu)) {
            continue;
        }
        if (!options.numa_nodes.empty()) {
            const auto path = "/sys/devices/system/cpu/cpu" + std::to_string(cpu) + "/node" +
                              std::to_string(options.numa_nodes[id]);
            if (!std::filesystem::exists(path)) {
                continue;
            }
        }
        CPU_SET(cpu, &selected);
    }
    if (CPU_COUNT(&selected) == 0) {
        throw std::invalid_argument("no allowed CPU matches the requested shard placement");
    }
    if (sched_setaffinity(0, sizeof(selected), &selected) != 0) {
        throw std::system_error(errno, std::generic_category(), "sched_setaffinity");
    }

    if (options.prefer_numa_memory) {
#ifdef SYS_set_mempolicy
        const auto node = options.numa_nodes[id];
        constexpr auto bits = sizeof(unsigned long) * 8;
        // Linux subtracts one from maxnode when copying the input mask.
        // Keep a spare bit even when the chosen node ends a word.
        std::vector<unsigned long> mask((node + 1UL) / bits + 1, 0);
        mask[node / bits] = 1UL << (node % bits);
        if (syscall(SYS_set_mempolicy, MPOL_PREFERRED, mask.data(), mask.size() * bits) != 0) {
            throw std::system_error(errno, std::generic_category(), "set_mempolicy");
        }
#else
        throw std::system_error(std::make_error_code(std::errc::not_supported), "set_mempolicy");
#endif
    }
#else
    (void)id;
    throw std::system_error(std::make_error_code(std::errc::not_supported), "shard placement");
#endif
}
} // namespace okonomiyaki::runtime::detail
