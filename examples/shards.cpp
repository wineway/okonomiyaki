#include <okonomiyaki/runtime/scheduler.hpp>

#include <iostream>
#include <numeric>
#include <utility>
#include <vector>

namespace rt = okonomiyaki::runtime;

rt::task<int> sum_partition() {
    std::pmr::vector<int> values(rt::this_shard::resource());
    values.resize(4);
    std::iota(values.begin(), values.end(), 1 + 4 * static_cast<int>(rt::this_shard::id()));
    co_await rt::this_shard::yield();
    co_return std::accumulate(values.begin(), values.end(), 0);
}

int main() {
    rt::scheduler scheduler{2};
    auto total = scheduler.submit(0, [&scheduler]() -> rt::task<int> {
        auto remote = scheduler.submit(1, sum_partition);
        const int left = co_await sum_partition();
        const int right = co_await std::move(remote);
        co_return left + right;
    });
    const int sum = total.get();
    std::cout << "sum(1..8) = " << sum << '\n';
    return sum == 36 ? 0 : 1;
}
