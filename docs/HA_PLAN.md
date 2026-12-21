# Multi-Coordinator HA via hashicorp/raft

## Context

Today `coordinator/main.go` is a single process: one `queue.Queue` in memory, one
`jobs.db` on disk, five gRPC handlers that mutate memory and then write SQLite as two
separate non-atomic steps. It is a single point of failure — if the coordinator dies,
every worker's `poll()` errors and the whole system stalls until a human restarts it.

The goal is 3 coordinator instances with Raft leader election, so one node can fail
without stopping job dispatch. Decision: the plan builds around four fixed design
decisions: (1) a 3-node quorum, (2) per-node SQLite written synchronously inside
`FSM.Apply`, (3) leader-local non-replicated heartbeats, and (4) a `NotLeader` error
detail for redirect.

---

## The central constraint: `FSM.Apply` must be deterministic

Every node applies the same log entries in the same order and must reach byte-identical
state. The existing queue is **not** deterministic — it calls `uuid.NewString()` inside
`EnqueueDelayed` (`internal/queue/queue.go`) and `time.Now()` inside
`Poll`, `Fail`, `Heartbeat`, and `RequeueStale`. If two nodes call `time.Now()` they can
disagree about whether a delayed job's `RunAfter` has elapsed and dispatch *different*
jobs for the same log index.

**Rule for the whole design: the leader resolves all non-determinism before proposing.**
Generated IDs and the current timestamp are fields on the command, not calls made inside
`Apply`. This drives the queue refactor in Stage 1.

---

## 1. How the FSM wraps `queue.Queue` + `store.Store`

New package `internal/fsm`:

```go
type FSM struct {
    q  *queue.Queue
    s  *store.Store
}
func (f *FSM) Apply(l *raft.Log) any
func (f *FSM) Snapshot() (raft.FSMSnapshot, error)
func (f *FSM) Restore(rc io.ReadCloser) error
```

### Commands

New internal proto file `proto/raftcmd.proto` (package `queue`, same `go_package`, so it
compiles into the existing `pb` package):

```protobuf
message Command {
  CommandType type      = 1;   // SUBMIT | POLL | COMPLETE | FAIL | REQUEUE_STALE
  int64       now_unix  = 2;   // leader-resolved clock for every command
  string      id        = 3;   // leader-generated UUID for SUBMIT; target id otherwise
  bytes       payload   = 4;   // SUBMIT
  int64       run_after = 5;   // SUBMIT
  string      reason    = 6;   // FAIL
  repeated string ids   = 7;   // REQUEUE_STALE (batch from one watchdog tick)
}
message QueueSnapshot {
  repeated Job    jobs  = 1;
  repeated string order = 2;
}
```

`Apply` unmarshals, switches on `type`, and for each command does **queue mutation then
SQLite write, synchronously, before returning** (decision #2).

| Command | Queue call | Store call |
|---|---|---|
| SUBMIT | `EnqueueWithID(id, payload, runAfter)` | `Save(job)` |
| POLL | `PollAt(now)` | `UpdateStatus(job)` |
| COMPLETE | `Complete(id)` then `Get(id)` | `UpdateStatus(job)` |
| FAIL | `FailAt(id, reason, now)` then `Get(id)` | `UpdateStatus(job)` |
| REQUEUE_STALE | `RequeueStaleAt(id, now)` per id | `UpdateStatus(job)` per id |

Return values from `Apply` are read by the leader only, via
`raft.ApplyFuture.Response()`. This is how `PollJob` gets its job back: `Apply` returns
`proto.Clone(job).(*pb.Job)`. Followers discard the return. Domain errors
(`ErrNoJobAvailable`, `ErrJobNotFound`, `ErrBadTransition`) are returned as values from
`Apply` — they are *deterministic* outcomes, every node computes the same one, and the
leader maps them to gRPC codes with the existing `grpcErrFromQueue`.

### Persist failure inside Apply

A SQLite write failure is **not** a deterministic outcome — one node can fail while two
succeed. There is no way to return an error and stay consistent, because
`hashicorp/raft` has already committed the entry and the in-memory mutation has already
happened. To hold decision #2's invariant ("if a node is up, its DB matches its FSM
exactly"), the FSM retries the write a bounded number of times and then **`log.Fatalf`s
the process**. Decision: a node that cannot persist takes itself out of
the cluster; the remaining two keep quorum and it recovers from the Raft log on restart.
This is a real behavior change from today's "log a warning and continue" — a transient
disk problem now crashes a node rather than silently diverging it.

### Snapshot / Restore

- `Snapshot()` takes the queue lock, marshals a `QueueSnapshot` (all jobs + the `order`
  slice) into a byte slice, releases the lock, and returns a snapshot object that just
  writes those bytes in `Persist`. Cheap and non-blocking, which matters because the
  queue never evicts terminal jobs.
- `Restore(rc)` unmarshals, rebuilds the queue from scratch, **and then rewrites the
  SQLite `jobs` table in a single transaction** (`DELETE FROM jobs` + bulk insert). This
  is required — without it a node restoring from a leader's snapshot would have a DB
  reflecting a different point in history.
- The `heartbeats` map is **excluded** from the snapshot (decision #3). It is
  leader-local ephemeral state.

### Heartbeats (decision #3)

`SendHeartbeat` never touches Raft. The handler calls `q.Heartbeat(id)` directly on the
local node — which, because of the leader-redirect interceptor, is always the leader.
The map stays inside `queue.Queue` but is now explicitly documented as non-replicated
local state. On promotion the node calls a new `q.ResetHeartbeats(time.Now())`, which
stamps every RUNNING job with "now", giving workers one full `heartbeatTimeout` window.

### SQLite tuning (decision #2)

In `internal/store/store.go`: add `_pragma=journal_mode(WAL)` and
`_pragma=synchronous(NORMAL)` to the DSN, raise `SetMaxOpenConns(1)` to ~8. Keep
`busy_timeout(5000)`. Note that `Apply` is single-threaded by Raft, so this mainly helps
concurrent readers (the loadtest's read-only handle) rather than the write path — the
throughput ceiling stays where decision #2 accepts it.

---

## 2. Running 3 instances

`coordinator/main.go` gains flags (it currently has zero — everything is a `const`):

| Flag | node1 | node2 | node3 |
|---|---|---|---|
| `--node-id` | `node1` | `node2` | `node3` |
| `--grpc-addr` | `:50051` | `:50052` | `:50053` |
| `--raft-addr` | `:51051` | `:51052` | `:51053` |
| `--data-dir` | `data/node1` | `data/node2` | `data/node3` |
| `--bootstrap` | `true` | `false` | `false` |

`--peers` is the **same string on all three nodes** and is how each learns about the
others:

```
node1=127.0.0.1:50051@127.0.0.1:51051,node2=...@...,node3=...@...
```

Two uses for it. First, `--bootstrap` on node1 calls `raft.BootstrapCluster` with all
three servers in the initial configuration — guarded by `raft.HasExistingState(...)` so
it is a no-op on every restart after the first. Second, it gives every node a static
`map[raft.ServerID]grpcAddr`. This map is necessary because `raft.LeaderWithID()` returns
the *Raft* address (`:51051`), which is not what a worker should connect to — the
`NotLeader` detail must carry the *gRPC* address.

Per-node layout:

```
data/node1/jobs.db          # this node's own SQLite mirror
data/node1/raft/raft.db     # raft-boltdb log + stable store
data/node1/raft/snapshots/  # raft.NewFileSnapshotStore
```

Raft wiring: `raft.NewTCPTransport` on `--raft-addr`, `raftboltdb.New` for log+stable
store, `raft.NewFileSnapshotStore(dir, 2, os.Stderr)`, `SnapshotThreshold` /
`SnapshotInterval` tuned down from defaults so the log stays bounded under load-test
volume. New deps: `github.com/hashicorp/raft`, `github.com/hashicorp/raft-boltdb/v2`.

Startup changes to `main()`:
- **Remove** the `st.GetUnfinished()` replay block (`coordinator/main.go`).
  SQLite is no longer the recovery source — the Raft log and snapshots are. Replaying
  from the DB *and* from the log would double-load.
- **Remove** the demo-job seeding block (`coordinator/main.go`) —
  with three nodes it would seed three times over, and the loadtest submits its own jobs.
- Add `signal.Notify` + `grpcServer.GracefulStop()` + `raft.Shutdown()`, and give
  `watchStaleJobs` a stop channel. There is no shutdown path at all today.
- Subscribe to `raft.LeaderCh()`: on gaining leadership, call `q.ResetHeartbeats(now)`
  and start the watchdog; on losing it, stop the watchdog.

The watchdog runs **leader-only**, and its requeue now goes through `raft.Apply` with a
`REQUEUE_STALE` command carrying the stale id list and the leader's `now`.

---

## 3. Leadership check in the gRPC handlers

A single `grpc.UnaryInterceptor` rather than five copies of the same check:

```go
func leaderInterceptor(r *raft.Raft, grpcAddrs map[raft.ServerID]string) grpc.UnaryServerInterceptor
```

If `r.State() != raft.Leader`, it looks up `r.LeaderWithID()`, maps the returned
`ServerID` through `grpcAddrs`, and returns:

```go
st := status.New(codes.FailedPrecondition, "not leader")
st, _ = st.WithDetails(&pb.NotLeader{LeaderId: id, LeaderAddr: addr})
return nil, st.Err()
```

New message in `proto/queue.proto` (decision #4 — one new message, no changes to the
five existing response types):

```protobuf
message NotLeader {
  string leader_id   = 1;
  string leader_addr = 2;  // gRPC address; empty => election in progress, back off
}
```

When `LeaderWithID()` returns empty (election in progress), both fields are empty — the
worker backs off and retries rather than treating it as a hard failure.

**The interceptor is necessary but not sufficient.** Leadership can be lost between the
check and the `raft.Apply` call. Every handler must therefore also map
`raft.ErrNotLeader` / `raft.ErrLeadershipLost` from the `ApplyFuture` to the *same*
`NotLeader` response. This goes in one shared helper alongside `grpcErrFromQueue`.

Handler bodies then become uniform: validate args → build `pb.Command` (generating the
UUID and stamping `now` here, on the leader) → `raft.Apply(bytes, timeout)` → inspect
`f.Error()` then `f.Response()`. `SendHeartbeat` is the exception — it skips Raft
entirely and calls `q.Heartbeat` directly.

**Poll amplification.** Every `PollJob` would otherwise become a Raft log entry, even
when the queue is empty — with idle workers polling every 2s that is pure log growth. The
handler does a cheap read-only `q.HasEligible(now)` pre-check first and returns
`NotFound` without proposing when there is nothing to dispatch. The check is racy in the
harmless direction: a false positive just means `Apply` returns `ErrNoJobAvailable`.

**Worker side must change too.** Today `completeJob`/`failJob` do not retry despite the
comment claiming they do, and the address is hardcoded
(`worker/main.go`). A follower's redirect would silently orphan a job.
The worker needs a small client wrapper that holds the current leader address, decodes
the `NotLeader` detail via `status.FromError` + `details()`, reconnects, and retries.

---

## 4. Staged breakdown

Each stage is independently reviewable and leaves the tree building and passing tests.

### Stage 1 — Determinism prep (no Raft)
- `internal/queue`: add explicit-input variants — `EnqueueWithID(id, payload, runAfter)`,
  `PollAt(now)`, `FailAt(id, reason, now)`, `RequeueStaleAt(id, now)`. Existing
  `Enqueue`/`Poll`/`Fail`/`RequeueStale` become thin wrappers that generate the UUID /
  read the clock and delegate, so `reliability_test.go` keeps passing unchanged.
- Add `ResetHeartbeats(now)`, `HasEligible(now)`, `Export() ([]*pb.Job, []string)`,
  `Import(jobs, order)`.
- Fix `Poll` returning an internal pointer instead of a clone.
- `internal/store`: WAL + `synchronous(NORMAL)` in the DSN, raise `SetMaxOpenConns`, add
  `ReplaceAll([]*pb.Job) error` (single transaction) for `FSM.Restore`.
- Coordinator unchanged and still runs single-node.

### Stage 2 — The FSM
- `proto/raftcmd.proto` + regenerate.
- `internal/fsm` implementing `raft.FSM`, with the bounded-retry-then-fatal persist
  policy.
- Unit tests: apply a command sequence to two independent FSM instances and assert
  identical queue state and identical DB contents; snapshot → restore → assert
  round-trip including the SQLite rewrite.
- Still not wired into the coordinator.

### Stage 3 — Raft node + multi-instance config
- Flags, `--peers` parsing, per-node data dirs, transport/log store/snapshot store.
- Rewrite `main()`: drop DB replay and demo seeding, add signal handling and graceful
  shutdown, add `LeaderCh()` watcher (heartbeat reset + watchdog start/stop).
- Handlers routed through `raft.Apply`; watchdog proposes `REQUEUE_STALE`.
- Verify as a **single-node** cluster first (`--bootstrap` with only node1 in `--peers`)
  so Raft plumbing is proven before HA is introduced.

### Stage 4 — Leader redirect
- `NotLeader` message in `queue.proto`, the unary interceptor, and the shared
  `raft.ErrNotLeader` → `NotLeader` mapping in handlers.
- Worker client wrapper: leader tracking, redirect handling, backoff on empty
  `leader_addr`, and real retries for `CompleteJob`/`FailJob`.
- First true 3-node run.

### Stage 5 — Scripts, load test, failover verification
- `start-system.sh`: start 3 coordinators with distinct flags, log files, and `.pids`
  lines. **Keep the existing exact-PID discipline** — record each `$!`, never
  `pkill`/`kill -f`. `stop-system.sh`'s `ps -o command=` guard already substring-matches
  the coordinator binary path, so it covers all three.
- `cmd/loadtest`: it currently opens `jobs.db` read-only and polls it directly, which
  assumes one shared file. Point it at a specific node's `data/nodeN/jobs.db` via the
  existing `--db` flag, and teach its submit path to follow `NotLeader` redirects.
- Failover test: submit load, `kill -9` the leader by exact PID mid-run, confirm
  re-election, confirm workers redirect, confirm all jobs still reach a terminal state.

---

## Verification

1. `go build ./... && go test ./...` after every stage.
2. Stage 2: FSM determinism test — two FSMs, same command log, identical `Export()` and
   identical `SELECT * FROM jobs ORDER BY rowid`.
3. Stage 3: single-node cluster; submit and complete a job; restart the process and
   confirm state comes back from the Raft log with the DB matching.
4. Stage 4: start 3 nodes, point a worker at node2 or node3, confirm it receives the
   redirect and lands on the leader.
5. Stage 5 end-to-end:
   ```bash
   ./start-system.sh 4 && go run ./cmd/loadtest --jobs 500 --db data/node1/jobs.db
   ```
   Mid-run, kill the leader by its exact PID from `.pids`. Expect: election completes,
   workers redirect, 500/500 jobs terminal, and FINDINGS.md's ~1.8 jobs/sec baseline as the
   comparison point (throughput at this load is bounded by the workers' simulated job time).
6. Consistency check after the run: compare `SELECT id, status FROM jobs ORDER BY id`
   across all three `data/nodeN/jobs.db` files — they must be identical on any node that
   is up.

---

## Noted, not in scope

- **No worker fencing.** `CompleteJob`/`FailJob` carry only a job id, no worker identity.
  After a failover a stale worker can still complete a job that has been reassigned. This
  exists today; Raft does not make it worse but does make it easier to hit.
- `RequeueStale` still does not increment `retry_count` (see Known gaps in FINDINGS.md) — a poison-pill
  job can loop forever. Unchanged by this work.
- Incidental fix: `CompleteJob` today persists a zero-valued `pb.Job`, clobbering
  `retry_count`/`run_after` to 0 (`coordinator/main.go`). Routing through
  the FSM, which reads the real job back before persisting, fixes this for free.

---

## Deviations from the plan

- **Addresses come from `--peers`.** Stage 3 replaced the planned `--grpc-addr` and
  `--raft-addr` flags with addresses taken from each node's entry in `--peers`. The
  implemented flags are `--node-id`, `--peers`, `--data-dir` and `--bootstrap`.
- **The load test watches all three databases.** Instead of a single `--db` file,
  `cmd/loadtest` takes a comma-separated list (default: all three
  `data/nodeN/jobs.db` files) so it keeps reading correct state through a failover
  rather than stalling on a node that died.

---

## Status

All five stages are complete.

| Stage | Description | Commit |
|---|---|---|
| 1 | Determinism prep (no Raft) | `1d5a4de` |
| 2 | The FSM | `bd00fa8` |
| 3 | Raft node + multi-instance config | `cd22386` |
| 4 | Leader redirect | `c4e6736` |
| 5 | Scripts, load test, failover verification | `f19926f` |

### Known limitations

- **No worker fencing.** `CompleteJob`, `FailJob`, and `SendHeartbeat` carry only a job
  id, with no worker identity, so after a failover or a watchdog requeue a stale worker
  can still complete or fail a job that has been reassigned.
- **Heartbeat rescue never increments `retry_count`.** `RequeueStale` returns a job to
  PENDING without counting the attempt, so a job that reliably crashes every worker that
  runs it can loop indefinitely.
- **No `SubmitJob` idempotency.** The leader generates a fresh job id on every
  `SubmitJob`, so a client that retries after a lost response (for example across a
  failover where the first attempt had already committed) creates a duplicate job.

### Phase 2 status

All three limitations above are closed. The design is in
[FENCING_PLAN.md](FENCING_PLAN.md), and before and after chaos results are in
[FINDINGS.md](../FINDINGS.md).

- **Worker fencing.** Each dispatch increments a replicated `attempt` number
  inside `FSM.Apply`. `CompleteJob`, `FailJob` and `SendHeartbeat` carry it,
  and a report or heartbeat from any other attempt is rejected. Because the
  number is replicated, a new leader rejects the same stale attempts after a
  failover. Heartbeats stay leader-local as decided above, and a new leader
  turns them away as `Unavailable` until its post-election `Barrier` has
  finished, so it never judges a lease against a log it has not finished
  applying.
- **Rescue cap.** A heartbeat rescue now counts in `rescue_count`, separate
  from `retry_count`. The third rescue marks the job `PERMANENTLY_FAILED`
  with a reason instead of requeueing it.
- **SubmitJob idempotency.** An optional client key is stored on the job and
  checked inside `FSM.Apply`, so a retried submit returns the original job on
  every node, including one that caught up from a snapshot.

None of this adds a command type: the new data travels in new fields of the
existing commands and of `Job`, and the SQLite mirror gains matching columns.

| Stage | Description | Commit |
|---|---|---|
| 1a | Fencing token in the replicated state | `ec68ffd` |
| 1b | Fencing at the coordinator and worker | `f3dad63` |
| 2 | Idempotent effects | `0cc77ce` |
| 3 | SubmitJob idempotency keys | `b0550c3` |
| 4 | Rescue cap | `1b67b73` |
