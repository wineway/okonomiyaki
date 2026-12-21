#include "schedulers.hpp"

#include <boost/version.hpp>

namespace bench {
void run_shards(const cpu_list& cpus, std::string_view profile) {
    rt::scheduler_options options;
    if (profile == "no_batch") {
        options.batch_size = 1;
    } else if (profile == "no_states") {
        options.pool_future_states = false;
    } else if (profile == "no_jobs") {
        options.pool_remote_tasks = false;
    }
    options.cpus = {static_cast<unsigned>(cpus[workers]), static_cast<unsigned>(cpus[workers + 1])};
    rt::scheduler scheduler{2, options};
    auto submit = [&](std::size_t id) {
        return scheduler.submit(1, [id]() -> rt::task<std::size_t> { co_return id; });
    };
    scheduler.submit(0, [&] { return measure_shards<rt::task>(submit); }).get();
}
} // namespace bench

int main(int argc, char** argv) try {
    using namespace bench;
    const auto cpus = parse_cpus(argc, argv);
    const std::string_view name = argv[1];
    if (name == "shards" || name == "no_batch" || name == "no_states" || name == "no_jobs") {
        run_shards(cpus, name);
    } else if (name == "okonomiyaki") {
        run(okonomiyaki_backend{}, cpus);
    } else if (name == "asio") {
        run(asio_backend{}, cpus);
    } else if (name == "libcoro") {
        run(libcoro_backend{}, cpus);
    } else if (name == "concurrencpp") {
        run(concurrencpp_backend<>{}, cpus);
    } else if (name == "concurrencpp_future") {
        run(concurrencpp_backend<true>{}, cpus);
    } else {
        throw std::invalid_argument("unknown backend");
    }
} catch (const std::exception& error) {
    std::cerr << error.what() << "\nUsage: compare_schedulers BACKEND P0 P1 P2 P3 W0 W1 W2 W3\n"
              << "Boost " << BOOST_LIB_VERSION << ", compiler " << __VERSION__ << '\n';
    return 2;
}
