#!/usr/bin/env bash
# Profile the worker on a single pinned shard. A different runtime source
# tree can be supplied to profile old code with the very same benchmark.
set -euo pipefail
mode=${1:-perf}
cpu=${2:-2}
root=$(cd "$(dirname "$0")/../.." && pwd)
out=${3:-"$root/build/profile-$mode"}
runtime=${4:-"$root"}
flags=(-std=c++26 -O3 -DNDEBUG -g -pthread -I"$runtime/include")
mkdir -p "$out"

case "$mode" in
    perf)
        cat /proc/sys/kernel/perf_event_paranoid
        perf list >"$out/events.txt"
        ;;
    callgrind)
        flags+=(-DOKONOMIYAKI_CALLGRIND)
        ;;
    *)
        echo "Usage: $0 [perf|callgrind] [cpu] [output] [runtime-source]" >&2
        exit 2
        ;;
esac

for suite in calls local memory; do
    files=("$root/benchmarks/$suite.cpp")
    if [[ $suite == calls ]]; then
        files+=("$root/benchmarks/call_steps.cpp")
    fi
    binary="$out/$suite"
    "${CXX:-g++}" "${flags[@]}" "${files[@]}" "$runtime"/src/*.cpp -o "$binary"
    objdump --dwarf=info "$binary" | grep -c DW_TAG >"$binary.dwarf-count"
    if [[ $mode == perf ]]; then
        perf stat --all-user -r 5 -o "$binary.stat" \
            -e cycles,instructions,cache-misses,cache-references,branch-misses,branches \
            -- "$binary" "$cpu" >"$binary.stat-runs.txt"
        perf record -e cycles:u -o "$binary.data" -- "$binary" "$cpu" >"$binary.csv"
        perf report --stdio --no-header -i "$binary.data" >"$binary.report"
        perf annotate --stdio -i "$binary.data" >"$binary.annotate"
    else
        valgrind --tool=callgrind --instr-atstart=no --callgrind-out-file="$binary.cg" \
            "$binary" "$cpu" >"$binary.simulated.csv" 2>"$binary.log"
    fi
done

if [[ $mode == callgrind ]]; then
    # Only the measured regions are instrumented. Discard simulated time.
    python3 - "$out" <<'PY'
import csv
from pathlib import Path
import sys

directory = Path(sys.argv[1])
with (directory / 'instructions.csv').open('w') as output:
    writer = csv.writer(output, lineterminator='\n')
    writer.writerow(['suite', 'workload', 'operations', 'instructions', 'instructions_per_op'])
    for suite in ('calls', 'local', 'memory'):
        with (directory / f'{suite}.simulated.csv').open() as results:
            for index, row in enumerate(csv.DictReader(results), 1):
                profile = directory / f'{suite}.cg.{index}'
                lines = profile.read_text().splitlines()
                if f'desc: Trigger: Client Request: {row["workload"]}' not in lines:
                    raise ValueError(f'Unexpected dump {profile}')
                count = int(next(s for s in lines if s.startswith('summary:')).split()[1])
                n = int(row['operations'])
                writer.writerow([suite, row['workload'], n, count, f'{count/n:.3f}'])
PY
    cat "$out/instructions.csv"
fi
