"""Compare identical work with recording off, recording on, and live 99 Hz sampling."""

import argparse
from contextlib import contextmanager, nullcontext
import csv
import itertools
import os
from pathlib import Path
import re
import select
import signal
from statistics import median
import subprocess


OPERATIONS = {
    "yield_1": 2**29, "yield_64": 2**27, "nested": 2**25, "queued": 2**25,
    "when_all": 2**24, "submit": 2**23, "remote": 2**23,
}
COUNTERS = ("samples", "idle", "read_errors", "no_resume", "too_deep", "ring_full")
NATIVE_COUNTERS = ("native_joined", "native_missed", "native_too_deep")
CALLER_COUNTERS = ("callers_joined", "callers_missed", "callers_too_deep")


def read_line(stream, timeout):
    if not select.select([stream], [], [], timeout)[0]:
        raise TimeoutError("waiting for benchmark or profiler")
    return stream.readline()


@contextmanager
def worker(args, name, build):
    binary = build / "okonomiyaki_coro_bench"
    command = [binary, name, str(args.operations[name]), *map(str, args.cpus)]
    with subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                          text=True) as app:
        try:
            if read_line(app.stdout, 5) != "ready\n":
                raise RuntimeError(f"startup failed for {binary}")
            yield app
            app.stdin.close()
            if app.wait(timeout=5):
                raise RuntimeError(f"benchmark failed for {name}")
        finally:
            if app.poll() is None:
                app.kill()


def attach(args, pid, workers):
    profiler = args.builds["sampled"] / "okonomiyaki_coro_profiler"
    command = [profiler, "--pid", str(pid), "--freq", "99"]
    if args.coroutine_only:
        command.append("--coroutine-only")
    process = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE, bufsize=0)
    try:
        os.sched_setaffinity(process.pid, {args.sampler_cpu})
        for _ in range(workers):
            line = read_line(process.stderr, 5)
            if not line.startswith(b"Attached to worker "):
                raise RuntimeError(line.decode())
        return process
    except BaseException:
        process.kill()
        process.wait()
        raise


def measure(args, name, stage, app):
    sampler = None
    try:
        if stage == "sampled":
            sampler = attach(args, app.pid, 2 if name == "remote" else 1)
        app.stdin.write("\n")
        app.stdin.flush()
        elapsed = int(read_line(app.stdout, 30))
        if elapsed <= 0:
            raise RuntimeError(f"benchmark failed for {name}, {stage}")
        stats = {}
        if sampler:
            sampler.send_signal(signal.SIGINT)
            data, log = sampler.communicate(timeout=5)
            stats = {key: int(n) for key, n in re.findall(r"(\w+)=(\d+)", log.decode())}
            total = sum(int(line.split()[-1]) for line in data.splitlines())
            if (sampler.returncode or not total or stats.get("samples") != total
                    or stats.keys() != set(args.counters)):
                raise RuntimeError(f"invalid sample counts: {log!r}")
        return dict(workload=name, stage=stage, operations=args.operations[name],
                    elapsed_ns=elapsed, **stats)
    finally:
        if sampler and sampler.poll() is None:
            sampler.kill()
            sampler.wait()


def compare(args, name, order):
    sampled = args.builds["sampled"]
    recording = worker(args, name, sampled) if args.reuse_workers else nullcontext()
    with recording as shared:
        for stage in order:
            build = args.builds[stage]
            if shared and build == sampled:
                yield measure(args, name, stage, shared)
            else:
                with worker(args, name, build) as app:
                    yield measure(args, name, stage, app)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("off", type=Path, help="build directory without recording")
    parser.add_argument("on", type=Path, help="build directory with recording and profiler")
    parser.add_argument("--callers", type=Path,
                        help="also compare a build with creation traces and sample that build")
    parser.add_argument("--cpus", type=int, nargs=2, required=True)
    parser.add_argument("--sampler-cpu", type=int, required=True)
    parser.add_argument("--rounds", type=int, default=24)
    parser.add_argument("--reuse-workers", action="store_true",
                        help="share the recording process across both enabled stages of a round")
    parser.add_argument("--coroutine-only", action="store_true",
                        help="sample logical frames and IP without native unwinding")
    parser.add_argument("--output", type=Path, default=Path("coroutine_stack.csv"))
    args = parser.parse_args()
    args.builds = {"off": args.off, "recording": args.on}
    args.operations = OPERATIONS
    args.counters = COUNTERS if args.coroutine_only else COUNTERS + NATIVE_COUNTERS
    if args.callers:
        args.builds["callers"] = args.callers
        # Retaining function boundaries increases run time. Keep the work
        # identical across stages, with enough ticks even for short jobs
        # that spend part of their CPU time outside a coroutine.
        args.operations = {key: max(value // 4, 2**22) for key, value in OPERATIONS.items()}
        args.operations["interleaved"] = 2**22
        if not args.coroutine_only:
            args.counters += CALLER_COUNTERS
    args.builds["sampled"] = args.callers or args.on
    cpus = set(args.cpus + [args.sampler_cpu])
    if args.rounds < 1 or len(cpus) != 3 or not cpus <= os.sched_getaffinity(0):
        parser.error("use positive rounds and three distinct, available CPUs")

    orders = list(itertools.permutations(args.builds))
    times = {(name, stage): [] for name in args.operations for stage in args.builds}
    with args.output.open("w", newline="") as file:
        fields = ["round", "workload", "stage", "operations", "elapsed_ns", *args.counters]
        writer = csv.DictWriter(file, fields, lineterminator="\n")
        writer.writeheader()
        for trial in range(args.rounds):
            for index, name in enumerate(args.operations):
                order = orders[(trial + index) % len(orders)]
                for row in compare(args, name, order):
                    times[name, row["stage"]].append(row["elapsed_ns"] / row["operations"])
                    writer.writerow(dict(round=trial + 1, **row))
                file.flush()
            print(f"Completed {trial + 1}/{args.rounds}", flush=True)
    print("Median ns/op".ljust(14), *(stage.rjust(12) for stage in args.builds))
    for name in args.operations:
        print(name.ljust(14), *(f"{median(times[name, s]):12.4f}" for s in args.builds))


if __name__ == "__main__":
    main()
