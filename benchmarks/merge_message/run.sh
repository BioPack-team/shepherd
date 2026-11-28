#!/usr/bin/env bash
# Build the Rust runner, generate a workload (unless one is given), run every
# variant on each schedule, and compare their timings and merged responses.
#
#   ./run.sh                                  # synthetic: 11 callbacks, ~49 MB
#   ./run.sh out/my-workload                  # a directory from gen_messages.py
#   SCHEDULES="all 1,2,4,4 each" REPEAT=5 ./run.sh
#   GEN_ARGS="--rule-key contraindicated_for" SCHEDULES="all" ./run.sh
#
# Outputs go to out/<workload>/runs/.
set -euo pipefail
cd "$(dirname "$0")"

PY=${PYTHON:-python3}
REPEAT=${REPEAT:-3}
SCHEDULES=${SCHEDULES:-"all 1,2,4,4 each"}
# python-before (the merge before the GC and signature fixes), python (the
# worker as it is), rust-value, rust-typed, rust-typed-zstd4t; the first is the
# baseline the others are compared with.
VARIANTS=${VARIANTS:-"python-before python rust-value rust-typed"}

(cd rust && cargo build --release --quiet)
R=rust/target/release/merge_message_rs

WORKLOAD=${1:-}
if [ -z "$WORKLOAD" ]; then
    WORKLOAD=out/default
    [ -f "$WORKLOAD/manifest.json" ] || $PY gen_messages.py --out "$WORKLOAD" ${GEN_ARGS:-}
fi
RUNS="$WORKLOAD/runs"
mkdir -p "$RUNS"

for s in $SCHEDULES; do
    echo "=== schedule $s"
    timings=()
    messages=()
    for v in $VARIANTS; do
        out="$RUNS/$v-$s.json"
        msg="$RUNS/$v-$s.final.json.zst"
        case $v in
            python-before) $PY python_merge.py "$WORKLOAD" --schedule "$s" --repeat "$REPEAT" --before --out "$out" --save-message "$msg" >/dev/null ;;
            python) $PY python_merge.py "$WORKLOAD" --schedule "$s" --repeat "$REPEAT" --out "$out" --save-message "$msg" >/dev/null ;;
            rust-value) $R "$WORKLOAD" --schedule "$s" --repeat "$REPEAT" --variant value --out "$out" --save-message "$msg" >/dev/null ;;
            rust-typed) $R "$WORKLOAD" --schedule "$s" --repeat "$REPEAT" --variant typed --out "$out" --save-message "$msg" >/dev/null ;;
            rust-typed-zstd4t) $R "$WORKLOAD" --schedule "$s" --repeat "$REPEAT" --variant typed --threads 4 --out "$out" --save-message "$msg" >/dev/null ;;
            *) echo "unknown variant $v" >&2; exit 2 ;;
        esac
        timings+=("$out")
        messages+=("$msg")
    done
    $PY compare.py times "${timings[@]}"
    $PY compare.py messages "${messages[@]}"
done
