#include "native_stack.hpp"

#include <dwarf.h>
#include <gelf.h>

#include <algorithm>
#include <array>
#include <cstring>
#include <set>
#include <stdexcept>
#include <string_view>

namespace {
std::int32_t word(const void* address) {
    std::int32_t value;
    std::memcpy(&value, address, sizeof(value));
    return value;
}

// Fully static executables can omit the index even with unwind tables.
// Decode their .eh_frame once per module. The final 'R' augmentation byte
// specifies how the FDE encodes its start PC and address range.
void index_frames(Elf* elf, GElf_Addr bias, std::map<__u64, __u64>& ends) {
    GElf_Ehdr header;
    std::size_t strings;
    if (!gelf_getehdr(elf, &header) || elf_getshdrstrndx(elf, &strings) != 0) {
        return;
    }
    Elf_Scn* section = nullptr;
    GElf_Shdr shdr;
    while ((section = elf_nextscn(elf, section))) {
        const auto* name =
            gelf_getshdr(section, &shdr) ? elf_strptr(elf, strings, shdr.sh_name) : nullptr;
        if (name && std::string_view(name) == ".eh_frame") {
            break;
        }
    }
    auto* data = section ? elf_getdata(section, nullptr) : nullptr;
    if (!data) {
        return;
    }
    std::set<Dwarf_Off> relative;
    Dwarf_CFI_Entry entry;
    for (Dwarf_Off pos = 0, next; pos < data->d_size; pos = next) {
        if (dwarf_next_cfi(header.e_ident, data, true, pos, &next, &entry) != 0 || next <= pos) {
            break;
        }
        if (dwarf_cfi_cie_p(&entry)) {
            const auto& cie = entry.cie;
            if (std::string_view(cie.augmentation).ends_with('R') && cie.augmentation_data_size &&
                cie.augmentation_data[cie.augmentation_data_size - 1] ==
                    (DW_EH_PE_pcrel | DW_EH_PE_sdata4)) {
                relative.insert(pos);
            }
            continue;
        }
        const auto& fde = entry.fde;
        if (relative.contains(fde.CIE_pointer) && fde.end - fde.start >= 8) {
            const auto offset = fde.start - static_cast<const unsigned char*>(data->d_buf);
            const auto start = bias + shdr.sh_addr + static_cast<__u64>(offset) +
                               static_cast<__u64>(word(fde.start));
            if (const auto size = word(fde.start + 4); size > 0) {
                ends.emplace(start, start + static_cast<__u64>(size));
            }
        }
    }
}
} // namespace

// The regular Linux x86-64 .eh_frame_hdr index survives strip. Look up
// the exact resume entry, then check its PC-relative FDE and code size.
// An unfamiliar encoding must never turn a nearby function into a match.
__u64 native_stack::resume_end(__u64 resume) {
    auto* module = dwfl_addrmodule(session_.get(), resume);
    if (!module) {
        return 0;
    }
    auto& ends = ends_[module];
    if (auto it = ends.find(resume); it != ends.end()) {
        return it->second;
    }
    GElf_Addr bias;
    auto* elf = dwfl_module_getelf(module, &bias);
    std::size_t phnum, length;
    if (!elf || elf_getphdrnum(elf, &phnum) != 0) {
        return 0;
    }
    GElf_Phdr header{};
    for (std::size_t i = 0; i < phnum; ++i) {
        if (gelf_getphdr(elf, static_cast<int>(i), &header) && header.p_type == PT_GNU_EH_FRAME) {
            break;
        }
    }
    auto without_index = [&] {
        if (ends.empty()) {
            index_frames(elf, bias, ends);
        }
        return ends[resume];
    };
    if (header.p_type != PT_GNU_EH_FRAME || header.p_filesz < 12) {
        return without_index();
    }
    const char* image = elf_rawfile(elf, &length);
    if (!image || header.p_offset > length || header.p_filesz > length - header.p_offset) {
        return 0;
    }
    const char* table = image + header.p_offset;
    constexpr unsigned char encoding[] = {1, DW_EH_PE_pcrel | DW_EH_PE_sdata4, DW_EH_PE_udata4,
                                          DW_EH_PE_datarel | DW_EH_PE_sdata4};
    if (std::memcmp(table, encoding, sizeof(encoding)) != 0) {
        return without_index();
    }
    const auto count = static_cast<std::uint32_t>(word(table + 8));
    if (count > (header.p_filesz - 12) / 8) {
        return 0;
    }
    const auto base = bias + header.p_vaddr;
    std::size_t lo = 0, hi = count;
    while (lo < hi) {
        const auto mid = lo + (hi - lo) / 2;
        const auto* entry = table + 12 + mid * 8;
        const auto start = base + static_cast<__u64>(word(entry));
        if (start < resume) {
            lo = mid + 1;
        } else if (start > resume) {
            hi = mid;
        } else {
            const auto delta = static_cast<__u64>(word(entry + 4));
            const auto offset = header.p_offset + delta;
            if (offset > length || length - offset < 16) {
                return 0;
            }
            const char* fde = image + offset;
            const auto size = word(fde + 12);
            if (word(fde) < 12 || base + delta + 8 + static_cast<__u64>(word(fde + 8)) != resume ||
                size <= 0) {
                return 0;
            }
            const auto end = resume + static_cast<__u64>(size);
            ends.emplace(resume, end);
            return end;
        }
    }
    return 0;
}

namespace {
const Dwfl_Callbacks modules{.find_elf = dwfl_linux_proc_find_elf,
                             .find_debuginfo = nullptr,
                             .section_address = nullptr,
                             .debuginfo_path = nullptr};

const combined_sample& snapshot(void* arg) {
    return **static_cast<const combined_sample**>(arg);
}

const Dwfl_Thread_Callbacks callbacks{
    .next_thread = [](Dwfl*, void* arg, void** thread) -> pid_t {
        if (*thread) {
            return 0;
        }
        *thread = arg;
        return static_cast<pid_t>(snapshot(arg).logical.tid);
    },
    .get_thread = nullptr,
    .memory_read =
        [](Dwfl*, Dwarf_Addr address, Dwarf_Word* value, void* arg) {
            const auto& record = snapshot(arg);
            const auto offset = address - (record.regs[7] - NATIVE_RED_ZONE);
            if (offset > record.size || record.size - offset < sizeof(*value)) {
                return false;
            }
            std::memcpy(value, record.stack + offset, sizeof(*value));
            return true;
        },
    .set_initial_registers =
        [](Dwfl_Thread* thread, void* arg) {
            const auto& record = snapshot(arg);
            Dwarf_Word regs[16];
            std::copy_n(record.regs, 16, regs);
            dwfl_thread_state_register_pc(thread, record.logical.ip);
            return dwfl_thread_state_registers(thread, 0, 16, regs);
        },
    .detach = nullptr,
    .thread_detach = nullptr,
};

struct trace {
    __u64 resume;
    __u64 end;
    std::array<__u64, MAX_NATIVE_DEPTH> pcs{};
    std::size_t depth = 0;
    bool matched = false;
    bool overflow = false;
};

int visit(Dwfl_Frame* frame, void* arg) {
    auto& path = *static_cast<trace*>(arg);
    Dwarf_Addr pc;
    bool activation;
    if (!dwfl_frame_pc(frame, &pc, &activation) || !pc) {
        return DWARF_CB_ABORT;
    }
    // Return PCs point past the call, whereas the interrupted PC is exact.
    if (!activation) {
        --pc;
    }
    if (pc >= path.resume && pc < path.end) {
        path.matched = true;
        return DWARF_CB_ABORT;
    }
    if (path.depth == path.pcs.size()) {
        path.overflow = true;
        return DWARF_CB_ABORT;
    }
    path.pcs[path.depth++] = pc;
    return DWARF_CB_OK;
}
} // namespace

native_stack::native_stack(int pid) : pid_(pid), session_(dwfl_begin(&modules), dwfl_end) {
    if (!session_) {
        throw std::runtime_error("cannot initialize native unwinder");
    }
}

void native_stack::refresh() {
    can_refresh_ = true;
    dwfl_report_begin(session_.get());
    const int result = dwfl_linux_proc_report(session_.get(), pid_);
    auto removed = [](Dwfl_Module* module, void*, const char*, Dwarf_Addr, void* self) {
        static_cast<native_stack*>(self)->ends_.erase(module);
        return 0;
    };
    if (dwfl_report_end(session_.get(), removed, this) == 0 && result == 0 && !attached_) {
        attached_ = dwfl_attach_state(session_.get(), nullptr, pid_, &callbacks, &sample_);
    }
}

void native_stack::append_callers(const combined_sample& sample, std::vector<__u64>& stack) {
    const auto resume = sample.logical.pcs[0];
    const auto ip = sample.logical.ip;
    auto unwind = [&] {
        trace path{resume, resume_end(resume)};
        if (ip >= resume && ip < path.end) {
            path.matched = true; // Already in the coroutine itself.
        } else if (attached_ && path.end && sample.size) {
            sample_ = &sample;
            dwfl_getthread_frames(session_.get(), static_cast<pid_t>(sample.logical.tid), visit,
                                  &path);
            sample_ = nullptr;
        }
        return path;
    };
    auto path = unwind();
    // dlopen can place code even in gaps within a previously reported
    // module. Retry a failed join once per scan interval with fresh maps.
    if (can_refresh_ && !path.matched && !path.overflow) {
        refresh();
        can_refresh_ = false;
        path = unwind();
    }
    // Never append scheduler frames, a partial chain or a duplicate resume.
    if (path.overflow) {
        ++too_deep;
    } else if (!path.matched || (path.depth && path.pcs[0] != ip)) {
        ++missed;
    } else if (path.depth) {
        ++joined;
        for (auto i = path.depth; i > 1; --i) {
            stack.push_back(path.pcs[i - 1]);
        }
    }
}
