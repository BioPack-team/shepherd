#!/usr/bin/env bash
# One pathfinder query through every stage. See README.md.
#   GRAPH=... SHEPHERD_PY=... GANDALF_PY=... RETRIEVER_PY=... \
#       ./run.sh OUT SOURCE TARGET
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
work=$1 source=$2 target=$3
: "${GRAPH:?a built Gandalf graph}" "${SHEPHERD_PY:=python}"
: "${GANDALF_PY:?}" "${RETRIEVER_PY:?}" "${SEARCH:=$work.search}"
export REDIS_HOST=${REDIS_HOST:-127.0.0.1} REDIS_PORT=${REDIS_PORT:-6399}
[ -d "$SEARCH" ] || "$GANDALF_PY" "$here/gandalf_stage.py" prepare "$GRAPH" "$SEARCH"
mkdir -p "$work"
shepherd() {
    "$SHEPHERD_PY" "$here/shepherd_stage.py" "$1" "$SEARCH" "$work" "$source" "$target"
}
shepherd search
"$GANDALF_PY" "$here/gandalf_stage.py" lookups "$GRAPH" "$work"
"$RETRIEVER_PY" "$here/retriever_stage.py" "$work"
shepherd answer
"$GANDALF_PY" "$here/gandalf_stage.py" rehydrate "$GRAPH" "$work"
"$RETRIEVER_PY" "$here/retriever_stage.py" "$work"
shepherd finish
