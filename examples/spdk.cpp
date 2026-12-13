#include <okonomiyaki/runtime/scheduler.hpp>

#include <spdk/env.h>
#include <spdk/thread.h>

#include <iostream>
#include <memory>
#include <stdexcept>
#include <string>
#ifdef __linux__
#include <sched.h>
#endif

namespace rt = okonomiyaki::runtime;

namespace {
// The environment and thread library are process-wide. This single-shard
// example initializes them once, on the thread that polls the mailbox.
struct environment {
    environment(const environment&) = delete;
    environment& operator=(const environment&) = delete;

    environment() {
        spdk_env_opts opts{};
        opts.opts_size = sizeof(opts);
        spdk_env_opts_init(&opts);
        opts.name = "okonomiyaki";
        opts.no_pci = true;
        opts.no_huge = true;
        opts.mem_size = 64;
#ifdef __linux__
        // CPU 0 need not be available in the process's affinity mask.
        const auto cpu = sched_getcpu();
        if (cpu < 0) {
            throw std::runtime_error("sched_getcpu failed");
        }
        const auto mapping = "0@" + std::to_string(cpu);
        opts.core_mask = nullptr;
        opts.lcore_map = mapping.c_str();
#endif
        if (spdk_env_init(&opts) != 0) {
            throw std::runtime_error("spdk_env_init failed");
        }
        if (spdk_thread_lib_init_ext(nullptr, nullptr, 0, 4095) != 0) {
            spdk_env_fini();
            throw std::runtime_error("spdk_thread_lib_init_ext failed");
        }
    }

    ~environment() {
        spdk_thread_lib_fini();
        spdk_env_fini();
    }
};

class mailbox {
    environment env_;
    spdk_thread* thread_ = spdk_thread_create("mailbox", nullptr);
    bool draining_ = false;
    bool exit_sent_ = false;

    struct message {
        int value;
        rt::promise<int> reply;
    };

    static void increment(void* arg) noexcept {
        auto& msg = *static_cast<message*>(arg);
        msg.reply.set_value(msg.value + 1);
    }

    // spdk_thread_exit must run in the target SPDK thread's context.
    static void exit_thread(void* arg) noexcept {
        spdk_thread_exit(static_cast<spdk_thread*>(arg));
    }

public:
    mailbox() {
        if (!thread_) {
            throw std::runtime_error("spdk_thread_create failed");
        }
    }

    ~mailbox() {
        // Startup rollback may destroy the mailbox before its first poll.
        while (!spdk_thread_is_exited(thread_)) {
            poll(rt::poll_phase::draining);
        }
        spdk_thread_destroy(thread_);
    }

    rt::task<int> send(int value) {
        if (draining_) {
            throw std::runtime_error("SPDK is draining");
        }
        // The suspended coroutine owns the message until its callback runs.
        message msg{value, {}};
        auto result = msg.reply.get_future();
        if (spdk_thread_send_msg(thread_, increment, &msg) != 0) {
            throw std::runtime_error("spdk_thread_send_msg failed");
        }
        co_return co_await std::move(result);
    }

    rt::poll_result poll(rt::poll_phase phase) noexcept {
        if (phase == rt::poll_phase::draining && !exit_sent_) {
            draining_ = true;
            exit_sent_ = spdk_thread_send_msg(thread_, exit_thread, thread_) == 0;
        }
        const auto work = spdk_thread_poll(thread_, 8, 0);
        if (exit_sent_ && spdk_thread_is_exited(thread_)) {
            return rt::poll_result::drained;
        }
        return work > 0 ? rt::poll_result::busy : rt::poll_result::idle;
    }
};
} // namespace

int main() try {
    mailbox* client = nullptr;
    rt::scheduler_options options;
    options.make_pollers = [&](std::size_t) {
        std::vector<rt::poller> pollers;
        auto backend = std::make_unique<mailbox>();
        client = backend.get();
        pollers.emplace_back(
            [box = std::move(backend)](rt::poll_phase phase) noexcept { return box->poll(phase); });
        return pollers;
    };
    rt::scheduler scheduler{1, options};
    auto result = scheduler.submit(0, [client] { return client->send(41); });
    const auto value = result.get();
    scheduler.shutdown();
    std::cout << "SPDK message result = " << value << '\n';
    return value == 42 ? 0 : 1;
} catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
}
