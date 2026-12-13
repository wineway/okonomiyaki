#include <okonomiyaki/runtime/scheduler.hpp>

#include <mercury.h>
#include <mercury_proc.h>

#include <cstdint>
#include <iostream>
#include <memory>
#include <stdexcept>

namespace rt = okonomiyaki::runtime;

namespace {
void check(hg_return_t status) {
    if (status != HG_SUCCESS) {
        throw std::runtime_error(HG_Error_to_string(status));
    }
}

// The server and client share this one shard's context. Mercury holds a
// reference to the handle for each side, including on a self-forward.
hg_return_t increment(hg_handle_t handle) noexcept {
    std::uint32_t value = 0;
    auto status = HG_Get_input(handle, &value);
    if (status == HG_SUCCESS) {
        status = HG_Free_input(handle, &value);
    }
    if (status == HG_SUCCESS) {
        ++value;
        status = HG_Respond(handle, nullptr, nullptr, &value);
    }
    HG_Destroy(handle);
    return status;
}

class loopback {
    static constexpr hg_id_t rpc_id = 1;
    std::unique_ptr<hg_class_t, decltype(&HG_Finalize)> server_{HG_Init("na+sm", true),
                                                                HG_Finalize};
    std::unique_ptr<hg_context_t, decltype(&HG_Context_destroy)> context_{nullptr,
                                                                          HG_Context_destroy};
    rt::promise<std::uint32_t> reply_;
    bool pending_ = false;
    bool draining_ = false;
    hg_return_t error_ = HG_SUCCESS;

    // A failed progress call doesn't release Mercury's reference. Fail the
    // waiter once and keep polling until the callback returns the handle.
    void fail(hg_return_t status) noexcept {
        if (error_ == HG_SUCCESS) {
            error_ = status;
            if (pending_) {
                try {
                    check(status);
                } catch (...) {
                    reply_.set_exception(std::current_exception());
                }
            }
        }
    }

    static hg_return_t complete(const hg_cb_info* info) noexcept {
        auto& self = *static_cast<loopback*>(info->arg);
        const auto handle = info->info.forward.handle;
        self.pending_ = false;
        if (self.error_ == HG_SUCCESS) {
            try {
                check(info->ret);
                std::uint32_t value = 0;
                check(HG_Get_output(handle, &value));
                check(HG_Free_output(handle, &value));
                self.reply_.set_value(value);
            } catch (...) {
                self.reply_.set_exception(std::current_exception());
            }
        }
        return HG_Destroy(handle);
    }

public:
    loopback() {
        if (!server_) {
            throw std::runtime_error("HG_Init failed, check Mercury's NA SM support");
        }
        context_.reset(HG_Context_create(server_.get()));
        if (!context_) {
            throw std::runtime_error("HG_Context_create failed");
        }
        check(HG_Register(server_.get(), rpc_id, hg_proc_uint32_t, hg_proc_uint32_t, increment));
    }

    // A single RPC suffices to demonstrate suspension and resumption.
    rt::future<std::uint32_t> request(std::uint32_t value) {
        if (draining_) {
            throw std::runtime_error("Mercury is draining");
        }
        check(error_);
        auto result = reply_.get_future();
        hg_addr_t address = HG_ADDR_NULL;
        check(HG_Addr_self(server_.get(), &address));
        hg_handle_t handle = HG_HANDLE_NULL;
        const auto created = HG_Create(context_.get(), address, rpc_id, &handle);
        HG_Addr_free(server_.get(), address);
        check(created);
        const auto status = HG_Forward(handle, complete, this, &value);
        if (status != HG_SUCCESS) {
            HG_Destroy(handle);
            check(status);
        }
        pending_ = true;
        return result;
    }

    rt::poll_result poll(rt::poll_phase phase) noexcept {
        draining_ = phase == rt::poll_phase::draining;
        unsigned ready = 0, ran = 0;
        const auto progress = HG_Event_progress(context_.get(), &ready);
        if (progress != HG_SUCCESS) {
            fail(progress);
        }
        if (ready || progress != HG_SUCCESS) {
            const auto status = HG_Event_trigger(context_.get(), 16, &ran);
            if (status != HG_SUCCESS) {
                fail(status);
            }
        }
        if (draining_ && !pending_) {
            return rt::poll_result::drained;
        }
        return ran ? rt::poll_result::busy : rt::poll_result::idle;
    }
};
} // namespace

int main() try {
    loopback* client = nullptr;
    rt::scheduler_options options;
    options.make_pollers = [&](std::size_t) {
        std::vector<rt::poller> pollers;
        auto backend = std::make_unique<loopback>();
        client = backend.get();
        pollers.emplace_back(
            [rpc = std::move(backend)](rt::poll_phase phase) noexcept { return rpc->poll(phase); });
        return pollers;
    };
    rt::scheduler scheduler{1, options};
    auto result = scheduler.submit(
        0, [client]() -> rt::task<std::uint32_t> { co_return co_await client->request(41); });
    const auto value = result.get();
    scheduler.shutdown();
    std::cout << "Mercury loopback result = " << value << '\n';
    return value == 42 ? 0 : 1;
} catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
}
