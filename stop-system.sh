#!/usr/bin/env bash
#
# stop-system.sh
#
# Stops exactly the processes recorded in .pids by start-system.sh — nothing
# else. Never uses `pkill` / `kill -f <pattern>`.
#
# Each PID is killed only if it is (a) still alive and (b) still running one of
# our binaries, checked via `ps -o command=`. The command-name check guards
# against PID reuse, where the OS has recycled a recorded PID onto an unrelated
# process since start-system.sh ran.
#
set -uo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PIDFILE="$ROOT/.pids"
BINDIR="$ROOT/bin"

if [[ ! -f "$PIDFILE" ]]; then
  echo "stop-system: no $PIDFILE — nothing to stop."
  exit 0
fi

stopped=0
skipped=0

while read -r role pid _; do
  [[ -z "${pid:-}" ]] && continue

  if ! kill -0 "$pid" 2>/dev/null; then
    echo "stop-system: $role pid=$pid not running — skipping"
    continue
  fi

  cmd="$(ps -o command= -p "$pid" 2>/dev/null || true)"
  case "$cmd" in
    *"$BINDIR/coordinator"*|*"$BINDIR/worker"*)
      if kill -9 "$pid" 2>/dev/null; then
        echo "stop-system: killed $role pid=$pid"
        stopped=$((stopped + 1))
      else
        echo "stop-system: failed to kill $role pid=$pid" >&2
      fi
      ;;
    *)
      echo "stop-system: pid=$pid is NOT one of ours (cmd: ${cmd:-<gone>}) — skipping" >&2
      skipped=$((skipped + 1))
      ;;
  esac
done < "$PIDFILE"

echo "stop-system: $stopped stopped, $skipped skipped"
rm -f "$PIDFILE"
