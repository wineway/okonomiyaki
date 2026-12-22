#include "local_bench.hpp"

#include <array>
#include <charconv>
#include <cstddef>
#include <cstdint>
#include <iostream>
#include <string_view>
#include <type_traits>
#include <utility>

namespace rt = okonomiyaki::runtime;

namespace {
using local_bench::sample;
using local_bench::verify;
using word = std::uint64_t;
using packet = std::array<word, 8>;
enum class flow { stream, wait_push, handoff, reuse, batch };

std::string_view filter;
std::size_t iterations = 1U << 20;
bool matched = false;

bool selected(std::string_view name) {
    if (filter.empty() || filter == name) {
        matched = true;
        return true;
    }
    return false;
}

template <class T>
T message(std::size_t i) {
    if constexpr (std::is_integral_v<T>) {
        return static_cast<T>(i);
    } else {
        return {i, i + 1, i + 2, i + 3, i + 4, i + 5, i + 6, i + 7};
    }
}

rt::task<> ready(rt::spsc_queue<word, 64>& q, std::size_t count) {
    for (std::size_t i = 0; i < count; ++i) {
        verify(co_await q.push(i), true);
        verify((co_await q.pop()).value(), i);
    }
}

template <flow Flow, class Queue>
rt::task<> produce(Queue& q, std::size_t count) {
    for (std::size_t i = 0; i < count; ++i) {
        verify(co_await q.push(message<typename Queue::value_type>(i)), true);
        if constexpr (Flow == flow::handoff) {
            // Give the consumer a turn to wait on the next empty pop.
            co_await rt::this_shard::yield();
        }
    }
    q.close();
}

template <flow Flow, class Queue>
rt::task<> consume(Queue& q, std::size_t count) {
    using T = typename Queue::value_type;
    std::size_t i = 0;
    if constexpr (Flow == flow::batch) {
        for (;;) {
            auto values = co_await q.peek_batch();
            if (values.empty()) {
                break;
            }
            for (const auto& value : values) {
                verify(value == message<T>(i++), true);
            }
            q.consume(values.size());
        }
    } else if constexpr (Flow == flow::reuse) {
        T value{};
        while (co_await q.pop(value)) {
            verify(value == message<T>(i++), true);
        }
    } else {
        while (auto value = co_await q.pop()) {
            verify(*value == message<T>(i++), true);
            if constexpr (Flow == flow::wait_push) {
                // With one slot, the next push waits for this consumer.
                co_await rt::this_shard::yield();
            }
        }
    }
    verify(i, count);
}

rt::task<> join(rt::task<> first, rt::task<> second) {
    co_await rt::when_all{std::move(first), std::move(second)};
}

// Construct the buffer and both endpoints before the timed region.
template <flow Flow = flow::stream, class Queue>
rt::task<> transfer(const char* name, Queue& q) {
    if (selected(name)) {
        // Keep the exact same producer for each consumer API.
        auto writer = produce<Flow == flow::handoff ? flow::handoff : flow::stream>(q, iterations);
        auto reader = consume<Flow>(q, iterations);
        if constexpr (Flow == flow::handoff) {
            co_await sample(name, join(std::move(reader), std::move(writer)), iterations);
        } else {
            co_await sample(name, join(std::move(writer), std::move(reader)), iterations);
        }
    }
}

rt::task<> run(rt::scheduler&) {
    rt::spsc_queue<word, 64> fast;
    co_await ready(fast, 65536);
    if (selected("ready_64")) {
        co_await sample("ready_64", ready(fast, iterations), iterations);
    }
    rt::spsc_queue<word, 1> one, full, empty, batch_one;
    rt::spsc_queue<word, 7> seven, batch_seven;
    rt::spsc_queue<word, 64> batch, reuse;
    rt::spsc_queue<word, 1024> large;
    rt::spsc_queue<word> dynamic{64}, batch_dynamic{64};
    rt::spsc_queue<std::uint32_t, 64> small;
    rt::spsc_queue<packet, 64> packets, reuse_packets, batch_packets;
    co_await transfer("stream_1", one);
    co_await transfer("stream_7", seven);
    co_await transfer("stream_64", batch);
    co_await transfer("stream_1024", large);
    co_await transfer("dynamic_64", dynamic);
    co_await transfer<flow::wait_push>("wait_push", full);
    co_await transfer<flow::handoff>("handoff", empty);
    co_await transfer("u32_64", small);
    co_await transfer("packet_64", packets);
    co_await transfer<flow::reuse>("reuse_64", reuse);
    co_await transfer<flow::reuse>("reuse_packet_64", reuse_packets);
    co_await transfer<flow::batch>("batch_1", batch_one);
    co_await transfer<flow::batch>("batch_7", batch_seven);
    co_await transfer<flow::batch>("batch_64", fast);
    co_await transfer<flow::batch>("batch_dynamic_64", batch_dynamic);
    co_await transfer<flow::batch>("batch_packet_64", batch_packets);
}
} // namespace

int main(int argc, char** argv) {
    if (argc > 4) {
        std::cerr << "Usage: " << argv[0] << " [cpu [workload [messages]]]\n";
        return 2;
    }
    if (argc >= 3) {
        filter = argv[2];
    }
    if (argc == 4) {
        const std::string_view arg = argv[3];
        auto [end, error] = std::from_chars(arg.begin(), arg.end(), iterations);
        if (error != std::errc{} || end != arg.end() || !iterations) {
            std::cerr << "Expected a positive message count\n";
            return 2;
        }
    }
    int result = local_bench::measure(argc > 2 ? 2 : argc, argv, run);
    if (!matched) {
        std::cerr << "Unknown workload: " << filter << '\n';
        return 2;
    }
    return result;
}
