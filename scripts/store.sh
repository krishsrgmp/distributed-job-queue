#!/usr/bin/env bash
#
# scripts/store.sh TEST OUTDIR
#
# Looks for the reason the shared effect store slows down when several writers
# use it. No cluster is involved. TEST is one of:
#   flushers  one writer, while 0, 1, 2 or 4 goroutines keep the disk busy.
#             Nobody waits for the store's lock, so a slower step is the disk's.
#   pause     4 or 8 writers that pause before each effect for as long as a
#             poller's other steps take in full mode on 1 node. Nothing else uses
#             the disk, so a slower step is the wait for the lock.
#
# Environment, for short trial runs:
#   SECONDS_EACH  shortest timed part of a run (default 5)
#   ROUNDS        runs of each setup (default 3)
#
# Each run gets a folder in OUTDIR with output.txt, result.json, meta.txt and
# effects/. OUTDIR/summary.txt has every run and the medians. The first failed run
# stops the script, except for an effect store timeout, which is recorded.
#
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
STORE_TIMEOUT=3 # cmd/ceiling's exit code for an effect store timeout
JOB_LIMIT=60000 # far more than any run can finish; the time ends a run

die() {
  echo "store: $*" >&2
  exit 1
}

[[ $# -eq 2 && -n "$2" ]] || die "usage: [SECONDS_EACH=5] [ROUNDS=3] scripts/store.sh flushers|pause OUTDIR"
case "$1" in
  flushers) SETUPS=("1 flushers 0" "1 flushers 1" "1 flushers 2" "1 flushers 4") ;;
  pause)    SETUPS=("4 pause 31.5ms" "8 pause 33.3ms") ;;
  *) die "TEST must be flushers or pause, got \"$1\"" ;;
esac
SECONDS_EACH="${SECONDS_EACH-5}"
ROUNDS="${ROUNDS-3}"
for v in "$SECONDS_EACH" "$ROUNDS"; do
  case "$v" in
    ''|0*|*[!0-9]*) die "SECONDS_EACH and ROUNDS must be whole numbers, 1 or more, got \"$v\"" ;;
  esac
done
[[ ! -e "$2" ]] || die "$2 already exists; use a new OUTDIR"
[[ ! -e "$ROOT/.pids" ]] || die ".pids exists, so a cluster may be using the disk; run ./stop-system.sh first"
mkdir -p "$2"
OUT="$(cd "$2" && pwd -P)"
cd "$ROOT"

now() { date '+%Y-%m-%d %H:%M:%S %z'; }
power() {
  local source=""
  if command -v pmset > /dev/null; then
    source="$(pmset -g batt | sed -n "s/^Now drawing from '\(.*\)'.*/\1/p")"
  fi
  echo "${source:-unknown}"
}

go build -buildvcs=false -o bin/ceiling ./cmd/ceiling
for ((round = 1; round <= ROUNDS; round++)); do
  for setup in "${SETUPS[@]}"; do
    read -r c option value <<< "$setup"
    name="round$round-c$c-$option$value"
    dir="$OUT/$name"
    mkdir "$dir"
    # A little longer than the minimum: a run ends with its last effect, which can
    # be a pause earlier than the time limit.
    tool=(./bin/ceiling --mode store --concurrency "$c" "--$option" "$value" --jobs "$JOB_LIMIT"
      --duration "$SECONDS_EACH.2s" --min-wall "${SECONDS_EACH}s"
      --effects-dir "$dir/effects" --out "$dir/result.json")
    {
      echo "commit: $(git rev-parse HEAD)"
      echo "ceiling sha256: $(shasum -a 256 bin/ceiling | cut -d' ' -f1)"
      if [[ -z "$(git status --porcelain)" ]]; then echo "tree: clean"; else echo "tree: dirty"; fi
      echo "tool command: ${tool[*]}"
      echo "power at start: $(power)"
      echo "start: $(now)"
    } > "$dir/meta.txt"
    code=0
    "${tool[@]}" > "$dir/output.txt" 2>&1 || code=$?
    {
      echo "power at end: $(power)"
      echo "end: $(now)"
      echo "exit: $code"
    } >> "$dir/meta.txt"
    [[ "$code" -eq 0 || "$code" -eq "$STORE_TIMEOUT" ]] || die "$name failed: $(tail -n 1 "$dir/output.txt")"
    echo "store: $name: $(grep -E '^throughput|FAILED' "$dir/output.txt")"
  done
done
./bin/ceiling --summarize-store "$OUT" > "$OUT/summary.txt"
echo "store: all runs finished; see $OUT/summary.txt"
