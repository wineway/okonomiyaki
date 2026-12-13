#include "harness.hpp"

#include <seastar/core/alien.hh>
#include <seastar/core/app-template.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/core/smp.hh>
#include <seastar/util/later.hh>

#include <exception>

namespace bench {
namespace ss = seastar;

class seastar_backend {
    ss::alien::instance& alien;

    // The alien callback can be destroyed as soon as it returns a future.
    // Keep the job in the coroutine frame, independent of the callback.
    static ss::future<std::size_t> execute(job work) {
        work.start();
        for (std::size_t i = 0; i < work.yields; ++i) {
            co_await ss::yield();
        }
        co_return work.id;
    }

public:
    explicit seastar_backend(ss::alien::instance& instance) : alien(instance) {}

    auto submit(std::size_t shard, job work) {
        return ss::alien::submit_to(alien, shard, [work] { return execute(work); });
    }
};

ss::future<> run_external(ss::alien::instance& instance, const cpu_list& cpus) {
    // Shard 0 runs on the main thread. Only the external driver may block on
    // std::future::get(). Complete the Seastar promise back on its own shard.
    ss::promise<> finished;
    auto done = finished.get_future();
    std::jthread driver([&] {
        std::exception_ptr error;
        try {
            run(seastar_backend{instance}, cpus);
        } catch (...) {
            error = std::current_exception();
        }
        ss::alien::run_on(instance, 0, [&finished, error]() noexcept {
            if (error) {
                finished.set_exception(error);
            } else {
                finished.set_value();
            }
        });
    });
    co_await std::move(done);
}

ss::future<> run_shards(const cpu_list& cpus) {
    co_await ss::smp::invoke_on_all([cpus] { pin(cpus[workers + ss::this_shard_id()]); });
    co_await measure_shards<ss::future>([](std::size_t id) {
        return ss::smp::submit_to(1, [id]() -> ss::future<std::size_t> { co_return id; });
    });
}
} // namespace bench

int main(int argc, char** argv) try {
    using namespace bench;
    const auto cpus = parse_cpus(argc, argv);
    const std::string_view name = argv[1];
    if (name != "seastar" && name != "shards") {
        throw std::invalid_argument("expected seastar or shards");
    }
    const std::size_t count = name == "shards" ? 2 : workers;
    std::string mask;
    for (std::size_t i = 0; i < count; ++i) {
        if (i) {
            mask += ',';
        }
        mask += std::to_string(cpus[workers + i]);
    }
    std::vector<std::string> options{argv[0],
                                     "--smp",
                                     std::to_string(count),
                                     "--cpuset",
                                     mask,
                                     "--memory",
                                     "1G",
                                     "--reactor-backend",
                                     "epoll",
                                     "--default-log-level",
                                     "warn",
                                     "--logger-ostream-type",
                                     "stderr"};
    std::vector<char*> args;
    for (auto& option : options) {
        args.push_back(option.data());
    }
    args.push_back(nullptr);
    ss::app_template app;
    return app.run(static_cast<int>(options.size()), args.data(), [&] {
        return name == "shards" ? run_shards(cpus) : run_external(app.alien(), cpus);
    });
} catch (const std::exception& error) {
    std::cerr << error.what()
              << "\nUsage: compare_seastar {seastar|shards} P0 P1 P2 P3 W0 W1 W2 W3\n";
    return 2;
}
