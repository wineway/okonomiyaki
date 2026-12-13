#include "compare/harness.hpp"

#include <okonomiyaki/runtime/scheduler.hpp>

namespace rt = okonomiyaki::runtime;

namespace {
using result = rt::future<std::size_t>;

rt::task<std::size_t> value(std::size_t id) {
    co_return id;
}

// Vary the number published together without changing the number in flight.
// Include construction of the batch and every get() in the timed section.
void measure(const bench::cpu_list& cpus, std::size_t producers, bool paired, std::size_t window,
             std::size_t batch) {
    constexpr std::size_t total = 131072;
    const auto per = total / producers;
    rt::scheduler_options options;
    options.cpus.assign(cpus.begin() + bench::workers, cpus.end());
    rt::scheduler scheduler{bench::workers, options};
    bench::clock::time_point start;
    std::array<bench::clock::time_point, bench::workers> stops;
    std::barrier ready(producers, [&]() noexcept { start = bench::clock::now(); });
    std::vector<std::jthread> senders;
    for (std::size_t p = 0; p < producers; ++p) {
        senders.emplace_back([&, p] {
            bench::pin(cpus[p]);
            const auto target = paired ? p : 0;
            std::vector<result> pending;
            pending.reserve(window);
            auto run = [&](std::size_t n) {
                for (auto base = p * per; base < p * per + n; base += window) {
                    if (!batch) {
                        for (std::size_t i = 0; i < window; ++i) {
                            pending.push_back(
                                scheduler.submit(target, [base, i] { return value(base + i); }));
                        }
                    } else {
                        for (std::size_t i = 0; i < window; i += batch) {
                            auto part = scheduler.submit_external_batch(
                                target, batch,
                                [offset = base + i](std::size_t j) { return value(offset + j); });
                            for (auto& item : part) {
                                pending.push_back(std::move(item));
                            }
                        }
                    }
                    for (std::size_t i = 0; i < window; ++i) {
                        bench::check(pending[i].get(), base + i);
                    }
                    pending.clear();
                }
            };
            run(4096);
            ready.arrive_and_wait();
            run(per);
            stops[p] = bench::clock::now();
        });
    }
    senders.clear();
    auto stop = *std::max_element(stops.begin(), stops.begin() + producers);
    std::cout << producers << ',' << (paired ? producers : 1) << ',' << window << ',' << batch
              << ',' << total << ',' << bench::elapsed_ns(start, stop) << '\n';
}
} // namespace

int main(int argc, char** argv) {
    if (argc != 10) {
        std::cerr << "Usage: okonomiyaki_external BATCH P0 P1 P2 P3 W0 W1 W2 W3\n";
        return 2;
    }
    auto cpus = bench::parse_cpus(argc, argv);
    const auto batch = std::stoul(argv[1]);
    if (batch > 512 || (batch && 512 % batch)) {
        std::cerr << "Use 0 for submit or a power of two up to 512 for submit_external_batch\n";
        return 2;
    }
    std::cout << std::fixed << std::setprecision(0)
              << "producers,targets,window,batch,tasks,elapsed_ns\n";
    for (std::size_t window : {64, 512}) {
        if (batch > window) {
            continue;
        }
        for (std::size_t producers : {1, 2, 4}) {
            measure(cpus, producers, false, window, batch);
        }
        measure(cpus, 4, true, window, batch);
    }
}
