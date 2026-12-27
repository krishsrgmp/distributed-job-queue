#!/usr/bin/env bash
#
# start-system.sh [N_WORKERS]
#
# N_WORKERS defaults to 3. 0 starts the coordinators alone.
#
# Environment:
#   NODES         coordinators to start: 3 (the default) or 1
#   WORKER_FLAGS  extra flags passed to every worker, split on whitespace, e.g.
#                 WORKER_FLAGS="--failure-rate 0 --work-min 4s --work-max 6s"
#
# Starts a coordinator cluster plus N workers pointed at every node of it, and
# records every PID we spawn to .pids so stop-system.sh can kill exactly those
# processes. Three nodes survive one failure (a majority is 2). One node
# survives none; it is there to compare against.
#
# A cluster keeps the size it was first started with. Raft stores its membership
# in data/ and ignores --bootstrap after that, so asking for 3 nodes on 1-node
# data would really run node1 alone. The size is therefore recorded in
# data/cluster-size, and a mismatch is refused.
#
# We never stop these processes with `pkill` / `kill -f <pattern>` — pattern
# matching risks hitting unrelated processes, and that gets dangerous with
# three coordinator instances running the same binary. Exact PIDs only.
#
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$ROOT"

WORKERS="${1:-3}"
case "$WORKERS" in
  *[!0-9]*)
    echo "start-system: the worker count must be a whole number, 0 or more, got \"$WORKERS\"" >&2
    exit 1
    ;;
esac
WORKERS=$((10#$WORKERS)) # base 10, or a leading zero would mean octal
# Only unset means 3. An empty NODES is rejected below: it is more likely a
# caller's mistake than a request for the default.
NODES="${NODES-3}"
case "$NODES" in
  1|3) ;;
  *)
    echo "start-system: NODES must be 1 or 3, got \"$NODES\"" >&2
    exit 1
    ;;
esac
# Word-split WORKER_FLAGS into an array. Flag values must not contain spaces.
WORKER_ARGS=()
read -r -a WORKER_ARGS <<< "${WORKER_FLAGS:-}"
PIDFILE="$ROOT/.pids"
LOGDIR="$ROOT/logs"
BINDIR="$ROOT/bin"
DATADIR="$ROOT/data"
SIZEFILE="$DATADIR/cluster-size"

# The topology: the first NODES of these. Kept in one place so every process —
# coordinators via --peers, workers via --coordinators, this script's own
# leader-election check — agrees on the same addresses.
GRPC_ADDRS=(127.0.0.1:50051 127.0.0.1:50052 127.0.0.1:50053)
RAFT_ADDRS=(127.0.0.1:51051 127.0.0.1:51052 127.0.0.1:51053)
NODE_IDS=(node1 node2 node3)
NODE_IDS=("${NODE_IDS[@]:0:$NODES}")
PEERS=""
COORDINATORS=""
for i in "${!NODE_IDS[@]}"; do
  PEERS="${PEERS:+$PEERS,}${NODE_IDS[$i]}=${GRPC_ADDRS[$i]}@${RAFT_ADDRS[$i]}"
  COORDINATORS="${COORDINATORS:+$COORDINATORS,}${GRPC_ADDRS[$i]}"
done

if [[ -f "$PIDFILE" ]]; then
  echo "start-system: $PIDFILE already exists — a system may still be running." >&2
  echo "  run ./stop-system.sh first (or delete .pids if you're certain it's stale)." >&2
  exit 1
fi

# Refuse data that belongs to a cluster of another size. Node data with no record
# is from before sizes were recorded, when every cluster had 3 nodes.
data_size=""
if [[ -f "$SIZEFILE" ]]; then
  data_size="$(cat "$SIZEFILE")"
  case "$data_size" in
    1|3) ;;
    *)
      echo "start-system: $SIZEFILE should hold 1 or 3, but holds \"$data_size\"" >&2
      echo "  wipe $DATADIR to start a new cluster (this deletes its jobs)." >&2
      exit 1
      ;;
  esac
else
  for dir in "$DATADIR"/node*/; do
    # With no match, the pattern itself comes through; -d filters it out.
    if [[ -d "$dir" ]]; then data_size=3; fi
  done
fi
if [[ -n "$data_size" && "$data_size" != "$NODES" ]]; then
  echo "start-system: $DATADIR holds a $data_size-node cluster, but NODES is $NODES." >&2
  echo "  A cluster cannot change size. Either start it with NODES=$data_size, or wipe" >&2
  echo "  $DATADIR to start a new one (this deletes its jobs)." >&2
  exit 1
fi

mkdir -p "$LOGDIR" "$BINDIR" "$DATADIR"

# Build real binaries and run those directly. `go run` forks a child compiler
# process and execs the program as a grandchild, so the PID we'd capture from
# `$!` wouldn't be the process we need to kill.
echo "start-system: building binaries..."
go build -o "$BINDIR/coordinator" ./coordinator
go build -o "$BINDIR/worker" ./worker

# Record the size before any node can write state, so there is never state
# without a record.
echo "$NODES" > "$SIZEFILE"

: > "$PIDFILE"

echo "start-system: starting $NODES-node coordinator cluster..."
for i in "${!NODE_IDS[@]}"; do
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
for i in "${!NODE_IDS[@]}"; do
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
  for i in "${!NODE_IDS[@]}"; do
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
  echo "start-system: no leader within 10s — see $LOGDIR/coordinator-*.log" >&2
  echo "  no workers were started; run ./stop-system.sh to stop the coordinators." >&2
  exit 1
fi

echo "start-system: starting $WORKERS worker(s)${WORKER_FLAGS:+ with flags: $WORKER_FLAGS}..."
# Not seq: on macOS, `seq 1 0` counts down and prints 1 and 0.
for ((i = 1; i <= WORKERS; i++)); do
  # ${arr[@]+...} keeps an empty array from tripping `set -u` on bash 3.2.
  "$BINDIR/worker" --coordinators "$COORDINATORS" ${WORKER_ARGS[@]+"${WORKER_ARGS[@]}"} \
    > "$LOGDIR/worker-$i.log" 2>&1 &
  WPID=$!
  echo "worker $WPID" >> "$PIDFILE"
  echo "  worker $i      pid=$WPID  log=$LOGDIR/worker-$i.log"
done

echo "start-system: up — $(grep -c . "$PIDFILE") process(es) recorded in $PIDFILE"
echo "start-system: stop with ./stop-system.sh"
