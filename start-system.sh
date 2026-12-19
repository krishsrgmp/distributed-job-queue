#!/usr/bin/env bash
#
# start-system.sh [N_WORKERS]
#
# Environment:
#   WORKER_FLAGS  extra flags passed to every worker, split on whitespace, e.g.
#                 WORKER_FLAGS="--failure-rate 0 --work-min 4s --work-max 6s"
#
# Starts a 3-node coordinator cluster plus N workers pointed at all three, and
# records every PID we spawn to .pids so stop-system.sh can kill exactly those
# processes. Quorum is fixed at 3 nodes (majority of 2 survives 1 failure) —
# this script does not take a node count.
#
# We never stop these processes with `pkill` / `kill -f <pattern>` — pattern
# matching risks hitting unrelated processes, and that gets dangerous with
# three coordinator instances running the same binary. Exact PIDs only.
#
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$ROOT"

WORKERS="${1:-3}"
# Word-split WORKER_FLAGS into an array. Flag values must not contain spaces.
WORKER_ARGS=()
read -r -a WORKER_ARGS <<< "${WORKER_FLAGS:-}"
PIDFILE="$ROOT/.pids"
LOGDIR="$ROOT/logs"
BINDIR="$ROOT/bin"
DATADIR="$ROOT/data"

# Fixed 3-node topology. Kept in one place so every process — coordinators via
# --peers, workers via --coordinators, this script's own leader-election
# check — agrees on the same addresses.
GRPC_ADDRS=(127.0.0.1:50051 127.0.0.1:50052 127.0.0.1:50053)
RAFT_ADDRS=(127.0.0.1:51051 127.0.0.1:51052 127.0.0.1:51053)
NODE_IDS=(node1 node2 node3)
PEERS="${NODE_IDS[0]}=${GRPC_ADDRS[0]}@${RAFT_ADDRS[0]},${NODE_IDS[1]}=${GRPC_ADDRS[1]}@${RAFT_ADDRS[1]},${NODE_IDS[2]}=${GRPC_ADDRS[2]}@${RAFT_ADDRS[2]}"
COORDINATORS="${GRPC_ADDRS[0]},${GRPC_ADDRS[1]},${GRPC_ADDRS[2]}"

if [[ -f "$PIDFILE" ]]; then
  echo "start-system: $PIDFILE already exists — a system may still be running." >&2
  echo "  run ./stop-system.sh first (or delete .pids if you're certain it's stale)." >&2
  exit 1
fi

mkdir -p "$LOGDIR" "$BINDIR" "$DATADIR"

# Build real binaries and run those directly. `go run` forks a child compiler
# process and execs the program as a grandchild, so the PID we'd capture from
# `$!` wouldn't be the process we need to kill.
echo "start-system: building binaries..."
go build -o "$BINDIR/coordinator" ./coordinator
go build -o "$BINDIR/worker" ./worker

: > "$PIDFILE"

echo "start-system: starting 3-node coordinator cluster..."
for i in 0 1 2; do
  id="${NODE_IDS[$i]}"
  bootstrap_flag=""
  # Only node1 bootstraps. On a data dir that already has Raft state — a
  # restart, not a first run — Node.Start ignores the flag on its own, so it
  # is harmless to pass every time rather than tracking first-run separately.
  [[ "$id" == "node1" ]] && bootstrap_flag="--bootstrap"

  "$BINDIR/coordinator" \
    --node-id "$id" \
    --peers "$PEERS" \
    --data-dir "$DATADIR/$id" \
    $bootstrap_flag \
    > "$LOGDIR/coordinator-$id.log" 2>&1 &
  pid=$!
  echo "coordinator-$id $pid" >> "$PIDFILE"
  echo "  coordinator  id=$id  pid=$pid  grpc=${GRPC_ADDRS[$i]}  log=$LOGDIR/coordinator-$id.log"
done

# Let the cluster bind its ports and hold an election before workers dial in.
sleep 1
for i in 0 1 2; do
  id="${NODE_IDS[$i]}"
  pid="$(awk -v r="coordinator-$id" '$1==r{print $2}' "$PIDFILE")"
  if ! kill -0 "$pid" 2>/dev/null; then
    echo "start-system: $id exited immediately — see $LOGDIR/coordinator-$id.log" >&2
    exit 1
  fi
done

echo "start-system: waiting for a leader to be elected..."
leader=""
for _ in $(seq 1 100); do # up to ~10s
  for i in 0 1 2; do
    id="${NODE_IDS[$i]}"
    if grep -q "became leader" "$LOGDIR/coordinator-$id.log" 2>/dev/null; then
      leader="$id"
      break 2
    fi
  done
  sleep 0.1
done
if [[ -n "$leader" ]]; then
  echo "start-system: $leader is the leader"
else
  echo "start-system: WARNING — no leader observed within 10s; check $LOGDIR/coordinator-*.log" >&2
fi

echo "start-system: starting $WORKERS worker(s)${WORKER_FLAGS:+ with flags: $WORKER_FLAGS}..."
for i in $(seq 1 "$WORKERS"); do
  # ${arr[@]+...} keeps an empty array from tripping `set -u` on bash 3.2.
  "$BINDIR/worker" --coordinators "$COORDINATORS" ${WORKER_ARGS[@]+"${WORKER_ARGS[@]}"} \
    > "$LOGDIR/worker-$i.log" 2>&1 &
  WPID=$!
  echo "worker $WPID" >> "$PIDFILE"
  echo "  worker $i      pid=$WPID  log=$LOGDIR/worker-$i.log"
done

echo "start-system: up — $(grep -c . "$PIDFILE") process(es) recorded in $PIDFILE"
echo "start-system: stop with ./stop-system.sh"
