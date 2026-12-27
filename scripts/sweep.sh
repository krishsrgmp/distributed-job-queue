#!/usr/bin/env bash
#
# scripts/sweep.sh OUTDIR
#
# Measures throughput against worker count and cluster size: the load test at 2,
# 4 and 8 workers, on 1 and 3 nodes, with the workers' default flags. Every
# setup runs once per round, so slow drift (heat, background work) is spread
# over all of them instead of landing on one.
#
# Environment:
#   JOBS    jobs per run (default 500)
#   ROUNDS  runs of each setup (default 3)
#
# Every run WIPES data/ and logs/ and starts a new cluster. The script refuses to
# start while .pids exists.
#
# Each run gets a folder in OUTDIR, e.g. OUTDIR/round1-nodes3-workers4:
#   output.txt  everything start-system.sh, the load test and stop-system.sh said
#   logs/       every process's log
#   meta.txt    commit, checksums, flags, times and exit code
#
# Rerunning with the same OUTDIR skips runs whose exit code is 0. An unfinished
# or failed run is renamed, never deleted, and done again. If the commit, the
# binaries, start-system.sh or JOBS differ from those of a finished run, the
# script refuses: the results would not be comparable.
#
# The first failed run stops the sweep. Ctrl-C stops the cluster, then exits.
#
set -euo pipefail

WORKER_COUNTS=(2 4 8)
NODE_COUNTS=(1 3)
TIMEOUT=20m

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

die() {
  echo "sweep: $*" >&2
  exit 1
}

[[ $# -eq 1 && -n "$1" ]] || die "usage: [JOBS=500] [ROUNDS=3] scripts/sweep.sh OUTDIR"

JOBS="${JOBS-500}"
ROUNDS="${ROUNDS-3}"
for v in "$JOBS" "$ROUNDS"; do
  case "$v" in
    ''|0*|*[!0-9]*) die "JOBS and ROUNDS must be whole numbers, 1 or more, got \"$v\"" ;;
  esac
done

# Before building: replacing the binaries of a running cluster is not safe.
[[ ! -e "$ROOT/.pids" ]] || die ".pids exists, so a cluster may be running; run ./stop-system.sh first"

mkdir -p "$1"
OUT="$(cd "$1" && pwd -P)"
case "$OUT/" in
  "$(cd "$ROOT" && pwd -P)"/data/*|"$(cd "$ROOT" && pwd -P)"/logs/*)
    die "OUTDIR is inside data/ or logs/, which every run wipes" ;;
esac
cd "$ROOT"

# The sweep measures the default workers, whatever the caller's shell has set.
unset WORKER_FLAGS

# By default go stamps the commit and whether the tree is dirty into a binary, so
# editing any file would change the checksums. Without that, a different checksum
# means different code. start-system.sh's own builds inherit this. The commit and
# the state of the tree go into meta.txt instead.
export GOFLAGS="${GOFLAGS:+$GOFLAGS }-buildvcs=false"

now() { date '+%Y-%m-%d %H:%M:%S %z'; }
sum() { shasum -a 256 "$1" | cut -d' ' -f1; }

# identity prints what must be equal for two runs to be comparable.
identity() {
  echo "commit: $(git rev-parse HEAD)"
  echo "coordinator sha256: $(sum bin/coordinator)"
  echo "worker sha256: $(sum bin/worker)"
  echo "loadtest sha256: $(sum bin/loadtest)"
  echo "start-system.sh sha256: $(sum start-system.sh)"
  echo "jobs: $JOBS"
}
IDENTITY_LINES=6 # identity comes first in meta.txt

finished() { [[ -f "$1/meta.txt" ]] && grep -qx 'exit: 0' "$1/meta.txt"; }

# ── Stopping ─────────────────────────────────────────────────────────────────

RUN=""         # folder of the run in progress
STARTED=0      # 1 once this script may have started a cluster
LOADTEST_PID=""

# stop_cluster stops the cluster this script started, and waits until every
# recorded process is gone, so the next run finds its ports free.
stop_cluster() {
  [[ "$STARTED" -eq 1 ]] || return 0
  STARTED=0
  [[ -f .pids ]] || return 0
  local pids pid
  pids="$(awk '{print $2}' .pids)"
  ./stop-system.sh || return 1
  for pid in $pids; do
    for _ in $(seq 1 100); do # up to ~10s
      kill -0 "$pid" 2>/dev/null || continue 2
      sleep 0.1
    done
    echo "sweep: pid $pid is still running after stop-system.sh"
    return 1
  done
}

# close_run saves the run's logs and records how it ended.
close_run() {
  if [[ -d logs ]]; then cp -Rp logs "$RUN/logs"; fi
  {
    # More than one election means the leader changed during the run.
    echo "elections: $(cat logs/coordinator-*.log 2>/dev/null | grep -c 'coordinator: became leader')"
    echo "end: $(now)"
    echo "exit: $1"
  } >> "$RUN/meta.txt"
  RUN=""
}

# on_exit is the only cleanup, for errors and signals alike.
on_exit() {
  local code=$? run="$RUN"
  trap '' INT TERM HUP
  set +e
  if [[ -n "$run" ]]; then
    if [[ -n "$LOADTEST_PID" ]]; then
      kill "$LOADTEST_PID" 2>/dev/null
      wait "$LOADTEST_PID" 2>/dev/null
    fi
    stop_cluster >> "$run/output.txt" 2>&1 || echo "sweep: WARNING: could not stop the cluster cleanly; see $run/output.txt" >&2
    [[ "$code" -ne 0 ]] || code=1 # an unfinished run is never a success
    close_run "$code"
    echo "sweep: stopped during $(basename "$run") (exit $code); the cluster is down. See $run" >&2
  fi
  exit "$code"
}
trap on_exit EXIT
trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 143' TERM

# ── One run ──────────────────────────────────────────────────────────────────

run_one() {
  local round="$1" nodes="$2" workers="$3" dir="$4" out n
  local loadtest=(./bin/loadtest --jobs "$JOBS" --timeout "$TIMEOUT")
  if [[ "$nodes" -eq 1 ]]; then
    # The load test's defaults are the 3-node addresses.
    loadtest+=(--coordinators 127.0.0.1:50051 --db data/node1/jobs.db)
  fi

  if [[ -e "$dir" ]]; then
    n=1
    while [[ -e "$dir.unfinished-$n" ]]; do n=$((n + 1)); done
    mv "$dir" "$dir.unfinished-$n"
    echo "sweep: kept the earlier unfinished run as $(basename "$dir").unfinished-$n"
  fi
  [[ ! -e .pids ]] || die ".pids exists, so a cluster may be running; run ./stop-system.sh first"

  mkdir "$dir"
  out="$dir/output.txt"
  {
    echo "$IDENTITY"
    if [[ -z "$(git status --porcelain)" ]]; then
      echo "tree: clean"
    else
      echo "tree: dirty"
      git status --porcelain | sed 's/^/  /'
    fi
    echo "setup: round $round, $nodes node(s), $workers workers"
    echo "start command: NODES=$nodes ./start-system.sh $workers (no WORKER_FLAGS)"
    echo "load test command: ${loadtest[*]}"
    echo "start: $(now)"
  } > "$dir/meta.txt"
  RUN="$dir"

  rm -rf "$ROOT/data" "$ROOT/logs"

  # start-system.sh ignores Ctrl-C, so it always gets to record every PID it
  # starts. This script acts on the signal as soon as it returns.
  STARTED=1
  (trap '' INT TERM HUP; NODES="$nodes" exec ./start-system.sh "$workers") >> "$out" 2>&1 \
    || die "the cluster did not start"

  # start-system.sh has just rebuilt the binaries from the current source.
  [[ "$(identity)" == "$IDENTITY" ]] || die "the commit, the binaries or start-system.sh changed during the sweep"

  # What node1 really bootstrapped, not what it was asked for.
  grep "cluster: bootstrapping a new $nodes-node cluster" logs/coordinator-node1.log >> "$dir/meta.txt" \
    || die "node1's log does not say it bootstrapped a $nodes-node cluster"

  # In the background, because bash runs a trap only between foreground commands.
  "${loadtest[@]}" >> "$out" 2>&1 &
  LOADTEST_PID=$!
  wait "$LOADTEST_PID" || die "the load test failed"
  LOADTEST_PID=""

  # The load test exits 0 even if some submissions failed.
  grep -Eq "^jobs submitted +: $JOBS\$" "$out" || die "not all $JOBS jobs were submitted"

  stop_cluster >> "$out" 2>&1 || die "the cluster did not stop"
  # stop-system.sh counts only processes that were still running.
  grep -qx "stop-system: $((nodes + workers)) stopped, 0 skipped" "$out" \
    || die "a coordinator or worker died during the run"

  close_run 0
  echo "sweep:   $(awk -F' *: ' '/^wall-clock time/ {w=$2} /^throughput  / {t=$2} /^PERM/ {p=$2}
    END {print t ", " w ", " p " permanently failed"}' "$out")"
}

# ── The sweep ────────────────────────────────────────────────────────────────

echo "sweep: building binaries..."
go build -o bin/coordinator ./coordinator
go build -o bin/worker ./worker
go build -o bin/loadtest ./cmd/loadtest
IDENTITY="$(identity)"

for meta in "$OUT"/round*/meta.txt; do
  dir="$(dirname "$meta")"
  finished "$dir" || continue
  if ! changes="$(diff <(head -n "$IDENTITY_LINES" "$meta") <(echo "$IDENTITY"))"; then
    echo "$changes" >&2
    die "$(basename "$dir") was made with a different version or JOBS (< then, > now); use a new OUTDIR"
  fi
done

total=$((ROUNDS * ${#WORKER_COUNTS[@]} * ${#NODE_COUNTS[@]}))
k=0
for ((round = 1; round <= ROUNDS; round++)); do
  for workers in "${WORKER_COUNTS[@]}"; do
    # Both cluster sizes back to back: that is the closest comparison.
    for nodes in "${NODE_COUNTS[@]}"; do
      k=$((k + 1))
      name="round$round-nodes$nodes-workers$workers"
      if finished "$OUT/$name"; then
        echo "sweep: [$k/$total] $name already finished, skipping"
        continue
      fi
      echo "sweep: [$k/$total] $name started $(date '+%H:%M:%S')"
      run_one "$round" "$nodes" "$workers" "$OUT/$name"
    done
  done
done
echo "sweep: all $total runs finished; results are in $OUT"
