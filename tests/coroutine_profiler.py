"""Check actual perf-event samples against the target's unstripped ELF symbols."""

from collections import Counter
from contextlib import contextmanager
import os
from pathlib import Path
import re
import select
import shutil
import signal
import struct
import subprocess
import sys
import tempfile
import time


profiler, target, nm, strip = sys.argv[1:5]
profiler = str(Path(profiler).resolve())
record_callers = "--callers" in sys.argv[5:]
os.environ["LC_ALL"] = "C"


def addresses():
    result = {}
    symbols = subprocess.check_output([nm, "-CSn", "--defined-only", target], text=True)
    for line in symbols.splitlines():
        match = re.search(r"::(sample_\w+|native_\w+|caller_\w+|hot_loop)\(", line)
        if not match or ".cold" in line:
            continue
        name = match[1]
        pc, size = (int(field, 16) for field in line.split()[:2])
        if name == "hot_loop" or name.startswith(("native_", "caller_")):
            # GCC can specialize the first few recursive calls (.constprop.N).
            # Each copy is a real native frame with its own call site.
            result.setdefault(name, set()).update(range(pc, pc + size))
        elif ".actor" in line or ".resume" in line:
            result[name] = pc
            if name == "sample_body":
                result["body_range"] = range(pc, pc + size)
    return result


def check_samples(output, log, base, full, combined=True):
    print(log, end="")
    symbols = addresses()
    callers = combined and record_callers
    native = ("native_outer", "native_inner") if combined else ()
    calls = ("caller_depth",) * 8 if callers else ()
    recurse = ("native_recurse",) * 63
    root = ("sample_root", "caller_middle", "sample_middle", "caller_outer",
            "caller_inner", "sample_leaf") if callers else (
                "sample_root", "sample_middle", "sample_leaf")
    expected = {"sample_root": (*root, *native, "hot_loop")}
    if full:
        late = ("sample_late", "caller_inner", "sample_leaf") if callers else (
            "sample_late", "sample_leaf")
        limited = ("sample_limited", "caller_large", "sample_large") if callers else (
            "sample_limited", "sample_large")
        expected.update({
            "sample_late": (*late, *native, "hot_loop"),
            "sample_depth": (("sample_depth", *calls) * 63 +
                             ("sample_depth", *recurse, "hot_loop")),
            "sample_body": ("sample_body", "body_range"),
            "sample_native": ("sample_native", "hot_loop"),
            "sample_limited": (*limited, "hot_loop"),
            "sample_handoff": ("sample_handoff", "sample_relay", "sample_leaf",
                               *native, "hot_loop"),
            "sample_excess": ("sample_excess", "sample_depth", *calls, "sample_depth",
                              *recurse, "hot_loop"),
            "sample_leaf": ("sample_leaf", *native, "hot_loop"),  # Independent submit.
        })
    paths = {symbols[name]: frames for name, frames in expected.items()}
    seen = set()
    rows = set()
    total = 0
    for line in output.splitlines():
        assert re.fullmatch(r"0x[0-9a-f]+(;0x[0-9a-f]+){1,631} [1-9][0-9]*", line), line
        stack, count = line.split()
        assert stack not in rows
        rows.add(stack)
        total += int(count)
        pcs = tuple(int(word, 16) - base for word in stack.split(";"))
        if pcs[-1] not in symbols["hot_loop"] and pcs[-1] not in symbols["body_range"]:
            continue  # A phase transition, outside the stationary test loops.
        frames = paths[pcs[0]]
        assert len(pcs) == len(frames), (frames[0], len(pcs), len(frames), pcs[:12])
        for i, (pc, name) in enumerate(zip(pcs, frames)):
            match = pc == symbols[name] if name.startswith("sample_") else pc in symbols[name]
            assert match, (frames[0], i, name, hex(pc))
        seen.add(frames[0])
    assert seen == set(expected), (seen, set(expected))
    stats = dict(re.findall(r"(\w+)=(\d+)", log))
    assert int(stats["samples"]) == total and stats["ring_full"] == "0"
    if combined:
        assert int(stats["native_joined"]) > 0
    else:
        assert "native_joined" not in stats
    if callers:
        assert int(stats["callers_joined"]) > 0
        if full:
            assert int(stats["callers_missed"]) > 0 and int(stats["callers_too_deep"]) > 0
        else:
            assert int(stats["callers_joined"]) == total * 2
            assert stats["callers_missed"] == stats["callers_too_deep"] == "0"
    else:
        assert "callers_joined" not in stats
    if full:
        assert all(int(stats[key]) > 0 for key in (
            "idle", "read_errors", "too_deep", "native_missed", "native_too_deep"))


def read_line(stream):
    if not select.select([stream], [], [], 5)[0]:
        raise TimeoutError("waiting for worker or profiler")
    return stream.readline()


def finish(sampler):
    output, log = sampler.communicate(timeout=5)
    return output.decode(), log.decode()


def check_cli():
    # These checks need neither BPF privileges nor a perf installation.
    for args in (["record"], ["record", "-p", "1", "-i", "input"],
                 ["script", "-p", "1"], ["script", "--coroutine-only"]):
        result = subprocess.run([profiler, *args], capture_output=True)
        assert result.returncode == 2 and not result.stdout and b"Usage" in result.stderr
    with tempfile.TemporaryDirectory() as tmp:
        fifo = Path(tmp) / "pipe"
        os.mkfifo(fifo)
        for path in (fifo, Path(tmp) / "missing.data"):
            result = subprocess.run([profiler, "script", "-i", path], capture_output=True,
                                    timeout=5)
            assert result.returncode == 1 and not result.stdout and result.stderr


def check_recording(path, pid, log, base, full, combined):
    # Independently check the perf headers, metadata and per-event callchains
    # even on machines that only have the recording dependencies installed.
    data = path.read_bytes()
    magic, size, entry, attrs, length, pos, data_size = struct.unpack_from("<8s6Q", data)
    assert magic == b"PERFILE2" and size == attrs == 104 and length == entry
    assert pos == attrs + length and pos + data_size == len(data)
    event_type, _, config, freq, fields = struct.unpack_from("<IIQQQ", data, attrs)
    assert (event_type, config, fields) == (1, 0, 0x1a7)  # cpu-clock with callchain
    assert freq == (99 if combined else 199)
    workers = {int(tid) for tid in re.findall(r"Attached to worker (\d+)", log)}
    names, mappings, events = {}, {}, []
    lost = 0
    while pos < len(data):
        kind, _, size = struct.unpack_from("<IHH", data, pos)
        assert size >= 8 and not size % 8 and pos + size <= len(data)
        if kind == 10:  # PERF_RECORD_MMAP2
            process, _, start, span, offset = struct.unpack_from("<IIQQQ", data, pos + 8)
            assert process == pid and span
            mappings[range(start, start + span)] = offset
        elif kind == 3:  # PERF_RECORD_COMM
            process, tid = struct.unpack_from("<II", data, pos + 8)
            assert process == pid and tid in workers
            names[tid] = data[pos + 16:pos + 32].split(b"\0", 1)[0].decode()
            assert names[tid]
        elif kind == 9:  # PERF_RECORD_SAMPLE
            ip, process, tid, stamp, cpu, _, period, depth, context = struct.unpack_from(
                "<QIIQIIQQQ", data, pos + 8)
            assert process == pid and tid in names and stamp > 0 and period > 0
            assert 3 <= depth <= 633 and context == 2**64 - 512  # PERF_CONTEXT_USER
            assert size == 56 + 8 * depth
            pcs = struct.unpack_from(f"<{depth - 1}Q", data, pos + 64)
            assert pcs[0] == ip and any(pcs[-1] in region for region in mappings)
            events.append((stamp, tid, cpu, period, names[tid], pcs))
        elif kind == 13:  # PERF_RECORD_LOST_SAMPLES
            count, process = struct.unpack_from("<QI", data, pos + 8)
            assert size == 40 and count and process == pid
            lost += count
        else:
            assert kind == 68 and size == 8  # PERF_RECORD_FINISHED_ROUND
        pos += size
    assert {event[1] for event in events} == workers
    stats = dict(re.findall(r"(\w+)=(\d+)", log))
    assert lost == sum(int(stats[k]) for k in ("read_errors", "no_resume", "too_deep", "ring_full"))
    counts = Counter(";".join(map(hex, reversed(event[-1]))) for event in events)
    check_samples("".join(f"{key} {n}\n" for key, n in counts.items()), log, base, full, combined)

    if path.name == "perf.data":
        assert (path.parent / "perf.data.old").read_bytes() == b"previous recording"
        truncated = path.parent / "truncated.data"
        truncated.write_bytes(data[:-1])
        result = subprocess.run([profiler, "script", "-i", truncated], capture_output=True)
        assert result.returncode and not result.stdout and b"truncated" in result.stderr
    if not shutil.which("perf"):
        print("Linux perf not installed, checked binary samples only")
        return
    # Replay only after reaping the process. The first recording uses both
    # default filenames. The others exercise an explicit path containing spaces.
    options = [] if path.name == "perf.data" else ["-i", path, "--ns", "--no-demangle"]
    text = subprocess.check_output([profiler, "script", *options], cwd=path.parent, text=True)
    assert text.endswith("\n\n")
    samples = text.strip().split("\n\n")
    assert len(samples) == len(events)
    if not full:
        assert "hot_loop" in text and "sample_root" in text
        assert ("caller_middle" in text) == (combined and record_callers)
    for block, event in zip(samples, sorted(events, key=lambda e: e[0])):
        stamp, tid, cpu, period, comm, pcs = event
        first, *frames = block.splitlines()
        match = re.fullmatch(r"\s*(.+?)\s+(\d+)/(\d+)\s+\[(\d+)\]\s+(\d+)\.(\d+):"
                             r"\s+(\d+)\s+cpu-clock:u:\s*", first)
        assert match and match[1] == comm, first
        assert tuple(int(match[i]) for i in (2, 3, 4, 7)) == (pid, tid, cpu, period)
        assert len(match[6]) == (9 if options else 6)
        assert int(match[5] + match[6]) == stamp // (1 if options else 1000)
        printed = tuple(int(line.split()[0], 16) for line in frames)
        if printed != pcs:
            # Older perf (e.g. 5.17) prints file offsets for mapped user IPs.
            offsets = tuple(next((pc - region.start + off for region, off in mappings.items()
                                  if pc in region), pc) for pc in pcs)
            assert printed == offsets, (printed, pcs, offsets)


@contextmanager
def sample(pid, *options, directory=None):
    args = [profiler, "record", "-p"] if directory else [profiler, "--pid"]
    args.extend([str(pid), *options])
    # An initial buffered readline can consume diagnostics that communicate()
    # would then miss, including the final errno from a failed BPF load.
    with subprocess.Popen(args, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                          bufsize=0, cwd=directory) as sampler:
        try:
            first = read_line(sampler.stderr).decode()
            if not first.startswith("Attached "):
                output, error = finish(sampler)
                error = first + error
                assert not output, output
                # A rejected BPF program can also report EACCES. Only skip
                # identifiable permission failures, never a verifier error.
                if re.search(r"^(load BPF program: Operation not permitted|"
                             r"(open target maps|perf_event_open|attach perf event): "
                             r"(Operation not permitted|Permission denied))$", error, re.M):
                    print(error, file=sys.stderr)
                    sys.exit(77)
                raise RuntimeError(error)
            yield sampler, first
        finally:
            if sampler.poll() is None:
                sampler.kill()


def run(binary, full, directory=None):
    recordings = []
    app = subprocess.Popen([binary], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
    try:
        assert read_line(app.stdout) == "ready\n"
        base = 0
        with open(binary, "rb") as elf:
            if elf.read(18)[16:] == b"\x03\x00":  # ET_DYN
                maps = Path(f"/proc/{app.pid}/maps").read_text().splitlines()
                line = next(line for line in maps if line.endswith(str(Path(binary).resolve())))
                base = int(line.split("-")[0], 16)
        options = [] if full else ["--duration", "1"]
        if directory and full:
            options += ["--output", "deep stacks.data"]
        with sample(app.pid, *options, directory=directory) as (sampler, first):
            assert "99 Hz" in first
            if full:
                # Start a second worker after attach, retire it, then exercise
                # the depth limits, unreadable frames and a change of waiter.
                for phase in range(11):
                    time.sleep(0.65 if phase == 1 else 0.25)
                    app.stdin.write("\n")
                    app.stdin.flush()
                    if phase < 10:
                        assert read_line(app.stdout) == "ready\n"
                # Leave the exited target unreaped until the profiler stops.
            output, log = finish(sampler)
            assert sampler.returncode == 0, log
            if directory:
                assert not output
                recordings.append((directory / ("deep stacks.data" if full else "perf.data"),
                                   first + log, True))
            else:
                check_samples(output, first + log, base, full)
        if full:
            assert app.wait(timeout=5) == 0
        elif binary == target:
            # Also stop an open-ended run explicitly while the target is alive.
            options = ["-F", "199", "-o", "logical only.data"] if directory else ["--freq", "199"]
            with sample(app.pid, "--coroutine-only", *options, directory=directory) as (sampler, first):
                assert "199 Hz" in first
                time.sleep(0.25)
                sampler.send_signal(signal.SIGINT)
                output, log = finish(sampler)
                assert sampler.returncode == 0 and app.poll() is None
                if directory:
                    assert not output
                    recordings.append((directory / "logical only.data", first + log, False))
                else:
                    check_samples(output, first + log, base, False, combined=False)
    finally:
        app.kill()
        app.wait()
    for path, log, combined in recordings:
        check_recording(path, app.pid, log, base, full, combined)


check_cli()
run(target, False)
with tempfile.TemporaryDirectory() as tmp:
    (Path(tmp) / "perf.data").write_bytes(b"previous recording")
    run(target, False, Path(tmp))
    stripped = str(Path(tmp) / "target")
    subprocess.check_call([strip, "-o", stripped, target])
    run(stripped, True)
    run(stripped, True, Path(tmp))
    # A fully static build can have unwind records without a lookup table.
    subprocess.check_call([strip, "--remove-section=.eh_frame_hdr", "-o", stripped, target])
    run(stripped, False)
