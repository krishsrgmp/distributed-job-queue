#!/usr/bin/env bash
#
# start-system.sh [N_WORKERS]
#
# Starts the coordinator + N workers for load / HA / chaos testing and records
# every PID we spawn to .pids so stop-system.sh can kill exactly those processes.
#
# We never stop these processes with `pkill` / `kill -f <pattern>` — pattern
# matching risks hitting unrelated processes, and that gets dangerous once
# multiple coordinator instances run during HA testing. Exact PIDs only.
#
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$ROOT"

WORKERS="${1:-3}"
PIDFILE="$ROOT/.pids"
LOGDIR="$ROOT/logs"
BINDIR="$ROOT/bin"

if [[ -f "$PIDFILE" ]]; then
  echo "start-system: $PIDFILE already exists — a system may still be running." >&2
  echo "  run ./stop-system.sh first (or delete .pids if you're certain it's stale)." >&2
  exit 1
fi

mkdir -p "$LOGDIR" "$BINDIR"

# Build real binaries and run those directly. `go run` forks a child compiler
# process and execs the program as a grandchild, so the PID we'd capture from
# `$!` wouldn't be the process we need to kill.
echo "start-system: building binaries..."
go build -o "$BINDIR/coordinator" ./coordinator
go build -o "$BINDIR/worker" ./worker

: > "$PIDFILE"

echo "start-system: starting coordinator..."
"$BINDIR/coordinator" > "$LOGDIR/coordinator.log" 2>&1 &
COORD_PID=$!
echo "coordinator $COORD_PID" >> "$PIDFILE"
echo "  coordinator  pid=$COORD_PID  log=$LOGDIR/coordinator.log"

# Let the coordinator bind :50051 before workers dial it.
sleep 1
if ! kill -0 "$COORD_PID" 2>/dev/null; then
  echo "start-system: coordinator exited immediately — see $LOGDIR/coordinator.log" >&2
  rm -f "$PIDFILE"
  exit 1
fi

echo "start-system: starting $WORKERS worker(s)..."
for i in $(seq 1 "$WORKERS"); do
  "$BINDIR/worker" > "$LOGDIR/worker-$i.log" 2>&1 &
  WPID=$!
  echo "worker $WPID" >> "$PIDFILE"
  echo "  worker $i      pid=$WPID  log=$LOGDIR/worker-$i.log"
done

echo "start-system: up — $(grep -c . "$PIDFILE") process(es) recorded in $PIDFILE"
echo "start-system: stop with ./stop-system.sh"
