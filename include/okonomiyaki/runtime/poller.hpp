#pragma once

#include <cstddef>
#include <cstdint>
#include <functional>
#include <vector>

namespace okonomiyaki::runtime {

enum class poll_phase : std::uint8_t { running, draining };
enum class poll_result : std::uint8_t { idle, busy, drained };

// One bounded, nonblocking pass on the owning shard. During draining, stop
// admitting work and return drained only after resolving all pending operations.
// idle and busy both request another pass. Captures live until the worker exits.
using poller = std::move_only_function<poll_result(poll_phase) noexcept>;

// Invoked concurrently once per shard after placement and worker initialization.
// Return an empty list for shards that should retain adaptive sleep.
using poller_factory = std::function<std::vector<poller>(std::size_t shard_id)>;

} // namespace okonomiyaki::runtime
