#!/usr/bin/env bash
#
# scripts/ceiling.sh OUTDIR
#
# Finds how many jobs/sec the coordinator can handle: cmd/ceiling with 1 to 64
# pollers, on 1 and 3 nodes, in both of its modes. In every round it also runs
# the load test against 4 and 16 real workers with no simulated work, to check
# full mode against the real thing. Any setup whose median still rises by 10% or
# more from 32 to 64 pollers, over whole runs or up to the leader's first Raft
# snapshot, is then run with 128. Every setup runs once per round, so slow drift
# (heat, background work) is spread over all of them.
#
# With MODES=store it measures only the shared effect store, with no cluster:
#   MODES=store CONCURRENCY="1 4 8 16" scripts/ceiling.sh OUTDIR
#
# Environment. All but MODES are for short trial runs:
#   MODES        what to run (default "coordinator full workers"), or store
#   JOBS         jobs for every run, instead of the table in jobs_for. Also turns
#                off the minimum run time.
#   ROUNDS       runs of each setup (default 3)
#   CONCURRENCY  poller counts (default "1 4 8 16 32 64")
#
# Every run WIPES data/ and logs/ and starts a new cluster, except in store mode,
# which leaves both alone. The script refuses to start while .pids exists.
#
# Each run gets a folder in OUTDIR, e.g. OUTDIR/round1-full-nodes3-c16:
#   output.txt   everything start-system.sh, the tool and stop-system.sh said
#   result.json  the measurements (cmd/ceiling runs only)
#   applied.db   when each effect was applied (load test runs only)
#   effects/     the effect store (store mode only)
#   logs/        every process's log (not in store mode)
#   meta.txt     commit, checksums, flags, power source, times and exit code
# OUTDIR/summary.txt has every run, the medians and the ceilings.
#
# The first failed run stops the script, with one exception. With too many pollers
# in full or store mode, one can wait longer for the effect store's lock than its 5 s limit.
# That run has failed and gets no result, but more tries would not help, so it is
# recorded as exit code 3 and the script goes on. Ctrl-C stops the cluster, then
# exits.
#
# Rerunning with the same OUTDIR skips runs whose exit code is 0 or 3. An unfinished
# or failed run is renamed, never deleted, and done again. If the commit, the
# binaries, start-system.sh or the job count differ from those of a finished run,
# the script refuses: the results would not be comparable.
#
set -euo pipefail

NODE_COUNTS=(1 3)
WORKER_COUNTS=" 4 16 " # cross-checked with real workers
WORKER_RUN_FLAGS="--work-min 0 --work-max 0 --failure-rate 0"
LOADTEST_TIMEOUT=10m
MIN_SECONDS=20         # shortest timed part of a cmd/ceiling run
MIN_WORKER_SECONDS=30  # shortest load test
MIN_STORE_SECONDS=10   # shortest timed part of a store mode run
STORE_TIMEOUT=3        # cmd/ceiling's exit code for an effect store timeout

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

die() {
  echo "ceiling: $*" >&2
  exit 1
}

[[ $# -eq 1 && -n "$1" ]] || die "usage: [JOBS=n] [ROUNDS=3] [CONCURRENCY=\"1 4 8 16 32 64\"] scripts/ceiling.sh OUTDIR"

ROUNDS="${ROUNDS-3}"
read -r -a CONCURRENCIES <<< "${CONCURRENCY-1 4 8 16 32 64}"
[[ ${#CONCURRENCIES[@]} -gt 0 ]] || die "CONCURRENCY is empty"
read -r -a MODE_LIST <<< "${MODES-coordinator full workers}"
[[ ${#MODE_LIST[@]} -gt 0 ]] || die "MODES is empty"
for v in "${MODE_LIST[@]}"; do
  case "$v" in
    coordinator|full|workers|store) ;;
    *) die "MODES can hold coordinator, full, workers and store, got \"$v\"" ;;
  esac
done
for v in "${JOBS-1}" "$ROUNDS" "${CONCURRENCIES[@]}"; do
  case "$v" in
    ''|0*|*[!0-9]*) die "JOBS, ROUNDS and CONCURRENCY must be whole numbers, 1 or more, got \"$v\"" ;;
  esac
done
if [[ -n "${JOBS+set}" ]]; then
  MIN_SECONDS=0
  MIN_WORKER_SECONDS=0
  MIN_STORE_SECONDS=0
fi

# jobs_for MODE NODES C prints the job count for a setup: about 30 s of work, or
# 45 s for the load test and 15 s for store mode, at the rate seen in trial runs. A setup that turns out
# to be faster fails on the minimum run time instead of giving a short result.
jobs_for() {
  if [[ -n "${JOBS+set}" ]]; then
    echo "$JOBS"
    return
  fi
  case "$1-nodes$2-c$3" in
    coordinator-nodes1-c1)   echo 3200 ;;
    coordinator-nodes1-c2)   echo 4000 ;;
    coordinator-nodes1-c4)   echo 5500 ;;
    coordinator-nodes1-c8)   echo 9000 ;;
    coordinator-nodes1-c16)  echo 24000 ;;
    coordinator-nodes1-c32)  echo 50000 ;;
    coordinator-nodes1-c64)  echo 77000 ;;
    coordinator-nodes1-c128) echo 120000 ;;
    coordinator-nodes3-c1)   echo 1100 ;;
    coordinator-nodes3-c2)   echo 1500 ;;
    coordinator-nodes3-c4)   echo 1900 ;;
    coordinator-nodes3-c8)   echo 3000 ;;
    coordinator-nodes3-c16)  echo 5000 ;;
    coordinator-nodes3-c32)  echo 8000 ;;
    coordinator-nodes3-c64)  echo 12000 ;;
    coordinator-nodes3-c128) echo 18000 ;;
    full-nodes1-c1)          echo 2100 ;;
    full-nodes1-c2)          echo 2600 ;;
    full-nodes1-c4|full-nodes1-c8) echo 3000 ;;
    full-nodes1-c16|full-nodes1-c32|full-nodes1-c64|full-nodes1-c128) echo 2400 ;;
    full-nodes3-c1)          echo 1000 ;;
    full-nodes3-c2|full-nodes3-c16|full-nodes3-c32|full-nodes3-c64|full-nodes3-c128) echo 1200 ;;
    full-nodes3-c4|full-nodes3-c8) echo 1400 ;;
    store-nodes0-c1)         echo 28000 ;;
    store-nodes0-c4|store-nodes0-c8|store-nodes0-c16) echo 35000 ;;
    workers-nodes1-c4)       echo 4000 ;;
    workers-nodes1-c16)      echo 3200 ;;
    workers-nodes3-c4)       echo 2000 ;;
    workers-nodes3-c16)      echo 1600 ;;
    *) die "no job count for $1 mode, $2 node(s), C=$3; set JOBS, or add it to jobs_for" ;;
  esac
}

# Before building: replacing the binaries of a running cluster is not safe.
[[ ! -e "$ROOT/.pids" ]] || die ".pids exists, so a cluster may be running; run ./stop-system.sh first"

mkdir -p "$1"
OUT="$(cd "$1" && pwd -P)"
case "$OUT/" in
  "$(cd "$ROOT" && pwd -P)"/data/*|"$(cd "$ROOT" && pwd -P)"/logs/*)
    die "OUTDIR is inside data/ or logs/, which every run wipes" ;;
esac
cd "$ROOT"

# This script sets it for the runs with workers, whatever the caller's shell has.
unset WORKER_FLAGS

# By default go stamps the commit and whether the tree is dirty into a binary, so
# editing any file would change the checksums. Without that, a different checksum
# means different code. start-system.sh's own builds inherit this. The commit and
# the state of the tree go into meta.txt instead.
export GOFLAGS="${GOFLAGS:+$GOFLAGS }-buildvcs=false"

now() { date '+%Y-%m-%d %H:%M:%S %z'; }
# power prints "AC Power" or "Battery Power". macOS can run slower on battery.
power() {
  local source=""
  if command -v pmset > /dev/null; then
    source="$(pmset -g batt | sed -n "s/^Now drawing from '\(.*\)'.*/\1/p")"
  fi
  echo "${source:-unknown}"
}
sum() { shasum -a 256 "$1" | cut -d' ' -f1; }

# identity prints what must be equal for two runs of a setup to be comparable.
identity() {
  echo "commit: $(git rev-parse HEAD)"
  echo "coordinator sha256: $(sum bin/coordinator)"
  echo "worker sha256: $(sum bin/worker)"
  echo "ceiling sha256: $(sum bin/ceiling)"
  echo "loadtest sha256: $(sum bin/loadtest)"
  echo "start-system.sh sha256: $(sum start-system.sh)"
}
IDENTITY_LINES=7 # identity and the job count come first in meta.txt

finished() { [[ -f "$1/meta.txt" ]] && grep -Eqx "exit: (0|$STORE_TIMEOUT)" "$1/meta.txt"; }

# ── Stopping ─────────────────────────────────────────────────────────────────

RUN=""       # folder of the run in progress
CLUSTER=1    # 0 if that run needs no cluster
STARTED=0    # 1 once this script may have started a cluster
TOOL_PID=""  # cmd/ceiling or cmd/loadtest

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
    echo "ceiling: pid $pid is still running after stop-system.sh"
    return 1
  done
}

# close_run saves the run's logs and records how it ended.
close_run() {
  # In store mode, logs/ is from some earlier cluster.
  if [[ "$CLUSTER" -eq 1 && -d logs ]]; then cp -Rp logs "$RUN/logs"; fi
  {
    if [[ "$CLUSTER" -eq 1 ]]; then
      # More than one election means the leader changed during the run.
      echo "elections: $(cat logs/coordinator-*.log 2>/dev/null | grep -c 'coordinator: became leader')"
    fi
    echo "power at end: $(power)"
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
    if [[ -n "$TOOL_PID" ]]; then
      kill "$TOOL_PID" 2>/dev/null
      wait "$TOOL_PID" 2>/dev/null
    fi
    stop_cluster >> "$run/output.txt" 2>&1 || echo "ceiling: WARNING: could not stop the cluster cleanly; see $run/output.txt" >&2
    [[ "$code" -ne 0 ]] || code=1 # an unfinished run is never a success
    close_run "$code"
    echo "ceiling: stopped during $(basename "$run") (exit $code); no cluster is left running. See $run" >&2
  fi
  exit "$code"
}
trap on_exit EXIT
trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 143' TERM

# ── One run ──────────────────────────────────────────────────────────────────

# run_one NAME ROUND MODE NODES C. Mode "workers" is the load test against C real
# workers. The other modes are cmd/ceiling with C pollers and no workers. In mode
# "store", NODES is 0 and nothing is started.
run_one() {
  local name="$1" round="$2" mode="$3" nodes="$4" c="$5"
  local dir="$OUT/$name" jobs workers=0 flags="" out n wall tool code=0
  jobs="$(jobs_for "$mode" "$nodes" "$c")"
  out="$dir/output.txt"
  if [[ "$mode" == workers ]]; then
    workers="$c"
    flags="$WORKER_RUN_FLAGS"
    tool=(./bin/loadtest --jobs "$jobs" --timeout "$LOADTEST_TIMEOUT")
  elif [[ "$mode" == store ]]; then
    tool=(./bin/ceiling --mode store --concurrency "$c" --jobs "$jobs"
      --min-wall "${MIN_STORE_SECONDS}s" --effects-dir "$dir/effects" --out "$dir/result.json")
  else
    tool=(./bin/ceiling --mode "$mode" --concurrency "$c" --jobs "$jobs"
      --min-wall "${MIN_SECONDS}s" --out "$dir/result.json")
  fi
  if [[ "$nodes" -eq 1 ]]; then
    # Both tools default to the 3-node addresses.
    tool+=(--coordinators 127.0.0.1:50051 --db data/node1/jobs.db)
  fi

  if [[ -e "$dir" ]]; then
    n=1
    while [[ -e "$dir.unfinished-$n" ]]; do n=$((n + 1)); done
    mv "$dir" "$dir.unfinished-$n"
    echo "ceiling: kept the earlier unfinished run as $name.unfinished-$n"
  fi
  [[ ! -e .pids ]] || die ".pids exists, so a cluster may be running; run ./stop-system.sh first"

  mkdir "$dir"
  {
    echo "$IDENTITY"
    echo "jobs: $jobs"
    if [[ -z "$(git status --porcelain)" ]]; then
      echo "tree: clean"
    else
      echo "tree: dirty"
      git status --porcelain | sed 's/^/  /'
    fi
    echo "setup: round $round, $mode mode, $nodes node(s), C=$c"
    if [[ "$nodes" -gt 0 ]]; then
      echo "start command: ${flags:+WORKER_FLAGS=\"$flags\" }NODES=$nodes ./start-system.sh $workers"
    fi
    echo "tool command: ${tool[*]}"
    echo "power at start: $(power)"
    echo "start: $(now)"
  } > "$dir/meta.txt"
  CLUSTER=$((nodes > 0))
  RUN="$dir"

  if [[ "$CLUSTER" -eq 1 ]]; then
    rm -rf "$ROOT/data" "$ROOT/logs"

    # start-system.sh ignores Ctrl-C, so it always gets to record every PID it
    # starts. This script acts on the signal as soon as it returns.
    STARTED=1
    (trap '' INT TERM HUP; WORKER_FLAGS="$flags" NODES="$nodes" exec ./start-system.sh "$workers") >> "$out" 2>&1 \
      || die "the cluster did not start"
  fi

  # start-system.sh has just rebuilt the binaries from the current source.
  [[ "$(identity)" == "$IDENTITY" ]] || die "the commit, the binaries or start-system.sh changed since this script started"

  if [[ "$CLUSTER" -eq 1 ]]; then
    # What node1 really bootstrapped, not what it was asked for.
    grep "cluster: bootstrapping a new $nodes-node cluster" logs/coordinator-node1.log >> "$dir/meta.txt" \
      || die "node1's log does not say it bootstrapped a $nodes-node cluster"
  fi

  # In the background, because bash runs a trap only between foreground commands.
  "${tool[@]}" >> "$out" 2>&1 &
  TOOL_PID=$!
  wait "$TOOL_PID" || code=$?
  TOOL_PID=""
  [[ "$code" -eq 0 || ( "$code" -eq "$STORE_TIMEOUT" && ( "$mode" == full || "$mode" == store ) ) ]] \
    || die "the run failed: $(tail -n 1 "$out")"

  if [[ "$mode" == workers ]]; then
    # The load test exits 0 even if some submissions or jobs failed.
    grep -Eq "^COMPLETED +: $jobs\$" "$out" || die "not all $jobs jobs were COMPLETED"
    wall="$(awk -F' *: ' '/^wall-clock time/ {print $2}' "$out")" # such as 41.2s or 1m3.5s
    [[ "$wall" =~ [0-9]m[0-9] || ( "$wall" =~ ^([0-9]+)(\.[0-9]+)?s$ && "${BASH_REMATCH[1]}" -ge "$MIN_WORKER_SECONDS" ) \
      || "$MIN_WORKER_SECONDS" -eq 0 ]] || die "the load test took $wall, less than ${MIN_WORKER_SECONDS}s; it needs more jobs"
  fi

  if [[ "$CLUSTER" -eq 1 ]]; then
    stop_cluster >> "$out" 2>&1 || die "the cluster did not stop"
    # stop-system.sh counts only processes that were still running.
    grep -qx "stop-system: $((nodes + workers)) stopped, 0 skipped" "$out" \
      || die "a coordinator or worker died during the run"
  fi
  if [[ "$mode" == workers ]]; then
    cp data/effects/applied.db "$dir/"
    # A real worker reports such a job as failed, and it is retried.
    echo "effect store timeouts: $(cat logs/worker-*.log | grep -c 'not applied: .*SQLITE_BUSY')" >> "$dir/meta.txt"
  fi

  close_run "$code"
  if [[ "$code" -ne 0 ]]; then
    echo "ceiling:   no result: $(grep -o 'FAILED: .*' "$out")"
    return
  fi
  echo "ceiling:   $(awk -F' *: ' '/^wall-clock time/ {w=$2} /^throughput  / {t=$2} END {print t ", " w}' "$out")"
}

# ── The plan ─────────────────────────────────────────────────────────────────

# plan C... prints one line per run: round, mode, nodes, C.
plan() {
  local round c mode nodes node_counts
  for ((round = 1; round <= ROUNDS; round++)); do
    for c in "$@"; do
      for mode in "${MODE_LIST[@]}"; do
        # The real workers come right after full mode at the same C, and both
        # cluster sizes back to back: those are the closest comparisons.
        [[ "$mode" != workers || "$WORKER_COUNTS" == *" $c "* ]] || continue
        node_counts=("${NODE_COUNTS[@]}")
        [[ "$mode" != store ]] || node_counts=(0)
        for nodes in "${node_counts[@]}"; do
          echo "$round $mode $nodes $c"
        done
      done
    done
  done
}

# run_plan does every run in the plan on its standard input.
run_plan() {
  local lines=() line round mode nodes c name k=0
  # Read it all first: the runs must not share its standard input.
  while read -r line; do lines+=("$line"); done
  for line in ${lines[@]+"${lines[@]}"}; do
    read -r round mode nodes c <<< "$line"
    k=$((k + 1))
    name="round$round-$mode-nodes$nodes-c$c"
    if finished "$OUT/$name"; then
      echo "ceiling: [$k/${#lines[@]}] $name already finished, skipping"
      continue
    fi
    echo "ceiling: [$k/${#lines[@]}] $name started $(date '+%H:%M:%S')"
    run_one "$name" "$round" "$mode" "$nodes" "$c"
  done
}

# Every setup needs a job count. Find out now, not halfway through.
while read -r _ mode nodes c; do
  jobs_for "$mode" "$nodes" "$c" > /dev/null || exit 1
done < <(plan "${CONCURRENCIES[@]}")

echo "ceiling: building binaries..."
go build -o bin/coordinator ./coordinator
go build -o bin/worker ./worker
go build -o bin/ceiling ./cmd/ceiling
go build -o bin/loadtest ./cmd/loadtest
IDENTITY="$(identity)"

for meta in "$OUT"/round*/meta.txt; do
  dir="$(dirname "$meta")"
  finished "$dir" || continue
  [[ "$(basename "$dir")" =~ ^round[0-9]+-([a-z]+)-nodes([0-9]+)-c([0-9]+)$ ]] || continue
  jobs="$(jobs_for "${BASH_REMATCH[1]}" "${BASH_REMATCH[2]}" "${BASH_REMATCH[3]}")"
  if ! changes="$(diff <(head -n "$IDENTITY_LINES" "$meta") <(echo "$IDENTITY"; echo "jobs: $jobs"))"; then
    echo "$changes" >&2
    die "$(basename "$dir") was made with a different version or job count (< then, > now); use a new OUTDIR"
  fi
done

run_plan < <(plan "${CONCURRENCIES[@]}")

rising="$(./bin/ceiling --summarize "$OUT" --rising-at 64)"
if [[ -n "$rising" ]]; then
  echo "ceiling: still rising from 32 to 64 pollers, so running 128 for: $(echo "$rising" | tr '\n' ';')"
  run_plan < <(plan 128 | while read -r round mode nodes c; do
    if grep -qx "$mode $nodes" <<< "$rising"; then echo "$round $mode $nodes $c"; fi
  done)
fi

./bin/ceiling --summarize "$OUT" > "$OUT/summary.txt"
echo "ceiling: all runs finished; results are in $OUT, starting with summary.txt"
