"""Measure single-shard scheduling or allocation in fresh processes, rotating build order."""

import argparse
import csv
import math
from pathlib import Path
from statistics import median
import subprocess

TIMING = ["workload", "operations", "ns_per_op"]
SCHEDULING = [*TIMING, "frame_requests", "frame_misses", "future_allocations"]


def measure(binary, cpu):
    command = [binary.resolve()]
    if cpu is not None:
        command.append(str(cpu))
    data = subprocess.check_output(command, text=True, timeout=120)
    rows = csv.DictReader(data.splitlines())
    if rows.fieldnames not in (TIMING, SCHEDULING):
        raise ValueError(f"Invalid header from {binary}")
    result = {}
    for row in rows:
        if None in row or None in row.values():
            raise ValueError(f"Invalid row from {binary}: {row}")
        name = row["workload"]
        timing = float(row["ns_per_op"])
        if not name or name in result or not math.isfinite(timing) or timing <= 0:
            raise ValueError(f"Invalid measurement from {binary}: {row}")
        if int(row["operations"]) <= 0:
            raise ValueError(f"Invalid operation count from {binary}: {row}")
        if rows.fieldnames == SCHEDULING and (
            int(row["future_allocations"]) < 0
            or not 0 <= int(row["frame_misses"]) <= int(row["frame_requests"])
        ):
            raise ValueError(f"Invalid counts from {binary}: {row}")
        result[name] = row
    if not result:
        raise ValueError(f"Empty output from {binary}")
    return rows.fieldnames, result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path,
                        help="okonomiyaki_local, okonomiyaki_ready, okonomiyaki_when_all, "
                             "okonomiyaki_spsc_queue, okonomiyaki_calls or okonomiyaki_memory")
    parser.add_argument("--baseline", type=Path)
    parser.add_argument("--architecture", type=Path)
    parser.add_argument("--cpu", type=int, help="pin the worker to this CPU")
    parser.add_argument("--rounds", type=int, default=15)
    parser.add_argument("--output", type=Path, default=Path("local.csv"))
    args = parser.parse_args()
    if args.rounds < 1 or (args.cpu is not None and args.cpu < 0):
        parser.error("rounds must be positive and CPU must be nonnegative")
    stages = [(name, path) for name, path in (("baseline", args.baseline),
              ("architecture", args.architecture), ("current", args.binary)) if path]
    samples = {name: [] for name, _ in stages}
    operations = None
    with args.output.open("w", newline="") as output:
        writer = None
        for index in range(args.rounds):
            offset = index % len(stages)
            for stage, binary in stages[offset:] + stages[:offset]:
                fields, rows = measure(binary, args.cpu)
                counts = {name: row["operations"] for name, row in rows.items()}
                if writer is None:
                    writer = csv.DictWriter(output, ["round", "stage", *fields], lineterminator="\n")
                    writer.writeheader()
                    operations = counts
                if fields != writer.fieldnames[2:] or counts != operations:
                    raise ValueError(f"Workloads differ in {binary}")
                samples[stage].append(rows)
                for row in rows.values():
                    writer.writerow(dict(row, round=index + 1, stage=stage))
                output.flush()

    print("Median ns/op".ljust(18), *(name.rjust(14) for name in samples))
    for workload in operations:
        medians = [median(float(trial[workload]["ns_per_op"]) for trial in runs)
                   for runs in samples.values()]
        print(workload.ljust(18), *(f"{value:14.3f}" for value in medians))

    if "function" in operations:
        print("Relative to call".ljust(18), *(name.rjust(14) for name in samples))
        for workload in operations:
            ratios = [median(float(run[workload]["ns_per_op"]) /
                             float(run["function"]["ns_per_op"]) for run in runs)
                      for runs in samples.values()]
            print(workload.ljust(18), *(f"{ratio:13.2f}x" for ratio in ratios))


if __name__ == "__main__":
    main()
