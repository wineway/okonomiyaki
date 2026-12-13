"""Run each backend in its own process and rotate the order across trials."""

import argparse
import csv
import math
import os
from pathlib import Path
from statistics import median
import subprocess
import sys

BACKENDS = ["okonomiyaki", "asio", "libcoro", "concurrencpp", "concurrencpp_future"]
PROFILES = ["no_batch", "no_states", "no_jobs"]
SHARD_METRICS = [f"remote_batch{1 << i}_ns" for i in range(8)]
METRICS = [
    "yield_1_ns", "yield_64_ns", "rtt_p50_ns", "rtt_p99_ns",
    "rtt_nvcsw_per_op", "p1w1_y0_ops", "p1w1_y1_ops", "p1w1_y4_ops", "p1w1_y16_ops",
    "p1w1_y32_ops", "p1w1_y64_ops",
    "p1w4_ops", "p4w4_mixed_ops", "p4w4_paired_ops",
]


def choose_cpus(shards_only):
    available = sorted(os.sched_getaffinity(0))
    cores = {}
    for cpu in available:
        topology = Path(f"/sys/devices/system/cpu/cpu{cpu}/topology")
        key = (topology / "thread_siblings_list").read_text().strip()
        cores.setdefault(key, cpu)
    cpus = list(cores.values())
    if len(cpus) < (2 if shards_only else 8):
        print("Not enough physical cores. Some threads will share cores.", file=sys.stderr)
    if len(cpus) < 8:
        cpus += [cpu for cpu in available if cpu not in cpus]
        if shards_only:
            # The drivers read W0, W1. Reuse the first pair on smaller hosts.
            cpus = cpus[:2]
        cpus *= 8
    return list(map(str, cpus[:8]))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("--baseline", type=Path, help="include a previous Okonomiyaki binary")
    parser.add_argument("--seastar", type=Path, help="include the separate compare_seastar binary")
    parser.add_argument("--shards-only", action="store_true",
                        help="measure shard-to-shard round trips on two workers")
    parser.add_argument("--profiles", action="store_true",
                        help="also disable batching and each pool in turn with --shards-only")
    parser.add_argument("--rounds", type=int, default=15)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if args.rounds < 1:
        parser.error("--rounds must be positive")
    if args.profiles and not args.shards_only:
        parser.error("--profiles requires --shards-only")
    if args.baseline and args.seastar and not args.shards_only:
        parser.error("combining --baseline and --seastar requires --shards-only")

    cpus = choose_cpus(args.shards_only)
    if args.shards_only:
        print("Shard CPUs", *cpus[4:6], flush=True)
        backends = ["okonomiyaki"]
        if args.baseline:
            backends.insert(0, "baseline")
        if args.seastar:
            backends.append("seastar")
        if args.profiles:
            backends.extend(PROFILES)
        metrics = SHARD_METRICS
    else:
        print("Producer CPUs", *cpus[:4], "worker CPUs", *cpus[4:], flush=True)
        backends = ["baseline", "okonomiyaki"] if args.baseline else BACKENDS.copy()
        if args.seastar:
            backends.append("seastar")
        metrics = METRICS
    shard_cpus = cpus[4:6] if args.shards_only else cpus[4:]
    if args.seastar and len(set(shard_cpus)) < len(shard_cpus):
        parser.error("Seastar requires a separate logical CPU per shard")
    binaries = {"baseline": args.baseline, "seastar": args.seastar}
    samples = {name: [] for name in backends}
    path = args.output or Path("shards.csv" if args.shards_only else "comparison.csv")
    with path.open("w", newline="") as output:
        writer = csv.writer(output, lineterminator="\n")
        writer.writerow(["round", "backend", *metrics])
        for index in range(args.rounds):
            start = index % len(backends)
            for name in backends[start:] + backends[:start]:
                binary = binaries.get(name, args.binary)
                backend = "okonomiyaki" if name == "baseline" else name
                if args.shards_only and name not in PROFILES:
                    backend = "shards"
                row = subprocess.check_output(
                    [binary.resolve(), backend, *cpus], text=True, timeout=120
                )
                values = list(map(float, row.strip().split(",")))
                if len(values) != len(metrics) or not all(
                    math.isfinite(x) and (x >= 0 if key == "rtt_nvcsw_per_op" else x > 0)
                    for key, x in zip(metrics, values)
                ):
                    raise ValueError(f"Invalid measurement from {name}: {row}")
                samples[name].append(values)
                writer.writerow([index + 1, name, *values])
                output.flush()
            print(f"Round {index + 1}/{args.rounds}", flush=True)

    print("Median".ljust(19), *(name.rjust(21) for name in backends))
    for i, metric in enumerate(metrics):
        values = [median(row[i] for row in samples[name]) for name in backends]
        print(metric.ljust(19), *(f"{v:21.3f}" for v in values))


if __name__ == "__main__":
    main()
