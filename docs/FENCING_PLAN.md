# Phase 2: Fencing, idempotent effects, submit dedup, poison-pill cap

## Context

The Phase 1 harness (`cmd/chaos --scenario worker-pause`) failed check 3 in 5 of 5 runs.
The trace: worker-1 is paused mid-job, the watchdog requeues the job, worker-3 receives it,
and worker-1 resumes. Worker-1's work time ran out while it was stopped, so it writes its
side effect and its `CompleteJob` arrives first while the job is RUNNING. The coordinator
accepts it, so the stale worker gets the credit. Worker-3 then repeats the work. Three gaps
are behind this, all listed in FINDINGS.md and HA_PLAN.md:

1. **No fencing.** `CompleteJob`/`FailJob`/`SendHeartbeat` carry only a job id, so the
   coordinator can't tell which dispatch is reporting. `retry_count` can't fill the role
   because rescue never increments it, so both runs saw 0.
2. **Rescue never counts.** A job that crashes every worker loops forever.
3. **No SubmitJob idempotency.** A retry after a lost response creates a duplicate job.

Goal: close all three, keep `FSM.Apply` deterministic, and make the harness pass while it
still shows the work running twice ("ran twice, applied once").

**Rule carried over from HA:** anything not derived from replicated state is resolved by
the leader and travels on the `Command`. Everything below is either derived in `Apply` from
replicated job state, or is an input field on the command (a worker's attempt, a client's
key). Neither involves a clock or a random value inside `Apply`.

Decisions: a separate `rescue_count` with a ceiling of **3**, plus a live `poison` chaos
scenario (§4, §7); reusing a key with a different payload is
**rejected** (§3); the effect store is a **shared SQLite table with a primary key on
job_id** (§2); a worker honours revocation **only while the work is running** (§1).

---

## 1. Fencing: `attempt`

**Data.** `Job.attempt` (int32, proto field 6) is 0 until the first dispatch. Each
`PollJobResponse` hands out a lease, the pair (job id, attempt). New fields:
`CompleteJobRequest.attempt = 2`, `FailJobRequest.attempt = 3`,
`SendHeartbeatRequest.attempt = 2` and `Command.attempt = 8` (for COMPLETE and FAIL).

**Where it's incremented:** in `queue.PollAt`, at the PENDING→RUNNING transition
(`job.Attempt++`), which runs inside `FSM.Apply(CMD_POLL)`.

**Why that's deterministic:** the new value is `old attempt + 1`, a function of replicated
job state only. Every replica applies the same POLL entries in the same order to the same
state, so every replica gives the same job the same attempt. The leader *can't* choose the
value before proposing, because it doesn't know which job the POLL will pick until Apply
runs. Because the value is replicated (in-memory job, SQLite column, snapshot via `pb.Job`),
the token survives failover: a new leader that has passed its barrier holds the same attempt
numbers.

It stays separate from `retry_count`. A token must rise on *every* dispatch. `retry_count`
counts failures and drives backoff, and rescue doesn't touch it.

**The check runs inside Apply, not as a leader pre-check.** A REQUEUE_STALE plus a POLL can
commit between a pre-check and the COMPLETE entry, so a pre-check would be a
time-of-check/time-of-use race. In `queue.Complete(id, attempt)` and
`FailAt(id, attempt, reason, now)`:

| Job state vs request | Complete | Fail |
|---|---|---|
| RUNNING, same attempt | accept | accept |
| attempt differs | `ErrStaleAttempt` (wrapped with the current attempt) | same |
| COMPLETED, same attempt | **OK, no change.** This can only be this attempt's own commit, so it's a retry after a lost response. | n/a |
| any other non-RUNNING, same attempt | `ErrBadTransition` | `ErrBadTransition` |

Same-attempt FAIL isn't made idempotent. A PENDING job with an unchanged attempt is
ambiguous: it could be "our own fail" or "the watchdog reclaimed us".

**Heartbeats** stay leader-local. `queue.Heartbeat(id, attempt)` refreshes the map only if
the job is RUNNING with that attempt. Today a stale worker's heartbeat can keep a
re-dispatched job alive for the wrong worker. **Promotion gate:** a new leader may not have
applied the previous term's POLL entries yet. A heartbeat checked against that lagging
state would wrongly reject a valid lease, and the worker would drop its job. So
`SendHeartbeat` returns `Unavailable` ("leader catching up") until `watchLeadership`'s
`Barrier` has finished. That uses an atomic `ready` flag, set after the barrier and cleared
on step-down. The client already treats `Unavailable` as transient.

**Coordinator mapping:** `ErrStaleAttempt` becomes `FailedPrecondition` "job X: attempt N
superseded (job is on attempt M)". It must not be `Aborted`, which the client retries. A
request with `attempt == 0` is rejected with `InvalidArgument`. The coordinator logs every
stale rejection.

**Worker.** Every call carries `job.Attempt`, and the log lines include `attempt=N`. When a
heartbeat is rejected with a definitive answer (`FailedPrecondition` without a `NotLeader`
detail, or `NotFound`), the worker closes an `abandon` channel. The simulated work becomes
`select { timer | abandon }`. If abandoned, the worker logs "abandoning job … heartbeat
rejected", writes nothing, reports nothing, and goes back to polling. **Revocation
interrupts the work only.** Once the work has finished, the worker records and reports
anyway. A check just before the effect would still be a time-of-check/time-of-use race (the
lease can be revoked a microsecond later). The effect store (§2) is what makes a late write
safe, so the worker doesn't pretend a check can.

"Finished" is decided by the clock, not by which channel `select` happens to pick. When a
rejection arrives, the worker abandons only if the work's deadline has not yet passed. The
chaos runs showed why this matters: after a long SIGSTOP, the stale worker's work timer and
its heartbeat rejection become ready at the same instant (in all five final worker-pause
runs, the stale worker logged the rejection on the line before its execution record). With both ready, `select` picks at random, so
without the clock check the Phase 1 timeline would sometimes show one execution and
sometimes two. With it, the stale worker always finishes and writes, which keeps "ran
twice" observable.

**Why fencing is still needed once effects are idempotent:** without it, a stale `FailJob`
pushes a job that is RUNNING elsewhere into backoff (a third dispatch, and `retry_count`
burned). Stale heartbeats also mask a dead current worker. Fencing protects the
coordinator's state. The effect store protects the outside world.

## 2. Idempotent side effects

**Store:** `<effects-dir>/applied.db`, a SQLite file shared by all worker processes
(`busy_timeout(5000)`). It uses the `modernc.org/sqlite` driver the project already has.
It keeps SQLite's default rollback journal rather than WAL: every worker opens the file at
the same moment on startup, the store sees about one write per job so WAL's concurrent
readers buy nothing, and the default `synchronous=FULL` syncs each effect before the worker
reports completion, so killing a process cannot lose it. A power cut on a Mac still could:
see Known gaps in [FINDINGS.md](../FINDINGS.md#known-gaps).

```sql
CREATE TABLE IF NOT EXISTS applied_effects (
  job_id TEXT PRIMARY KEY, execution_id TEXT NOT NULL, worker_id TEXT NOT NULL,
  attempt INTEGER NOT NULL, applied_at_unix_nano INTEGER NOT NULL);
```

`effects.AppliedStore.Apply(a)` runs `INSERT … ON CONFLICT(job_id) DO NOTHING`. One row
affected means this execution won. Zero means it lost, and it `SELECT`s the winner. The
function returns `(winner, won, err)`. The unique key is what makes it first-write-wins, so
no read-then-write race exists. A real system would use the same pattern: an
idempotency-key table committed in the same transaction as the effect.

**Worker order:** work → per-execution record (**unchanged**: same `Record`, same file,
written for every execution) → on success, `AppliedStore.Apply` → report. It logs
"effect applied … execution=E" or "effect already applied by execution=E (attempt N);
not applied again". If `Apply` errors, the worker reports `FailJob` ("effect store: …")
instead of completing. So **COMPLETED ⇒ the effect is applied**: the completing attempt
either applied it or saw it applied.

**Harness check 3 is reworded** to "exactly one applied effect per completed job". It reads
`applied.db` read-only. It fails if a COMPLETED job has ≠1 applied row, or if an applied row
belongs to a job this run didn't submit. An applied row on a PERMANENTLY_FAILED job is
reported as a note (guarantee limit b), not a failure. The job table gains
`executions` (success records, by worker and attempt) and `applied (winner)` columns. The
summary line reads, for example, "1 job ran 2 times, applied once".

**Why a fencing-token check at the destination alone wouldn't fix the Phase 1 timeline.**
A fencing destination remembers the highest token it has seen and refuses lower ones. In
Phase 1 the *stale* worker (attempt 1) writes first, at +51.6 s. The destination has seen
no token for this job, so it accepts. Worker-3 (attempt 2) writes at +57.5 s, and 2 > 1, so
the destination accepts that too: the effect is applied twice. A fencing token *orders*
writers so an old one can't overwrite a newer one. It doesn't *deduplicate* them. It only
helps when the newer holder writes first. The destination also can't know that attempt 1
was revoked without asking the coordinator, and that question races too. Keying the write
by the job (the logical operation) makes the second write a no-op whatever the order.

## 3. SubmitJob idempotency

- `SubmitJobRequest.idempotency_key = 3` (optional, ≤ 256 bytes; `InvalidArgument` if
  longer). `SubmitJobResponse.deduplicated = 2`. `Command.idempotency_key = 9`.
  `Job.idempotency_key = 7`.
- **Dedup happens inside Apply.** The queue keeps `keys map[string]string` (key → job id),
  an index derived from the jobs and rebuilt by `Import`. In `applySubmit`, a non-empty key
  already in the index means no new job:
  - same `payload` as the stored job → return the existing job with `Deduplicated: true`;
  - different payload → `ErrIdempotencyConflict`, which maps to `AlreadyExists` ("key K
    belongs to job J"). The client doesn't retry it.

  Only the payload is compared, not `run_after`. The stored job's `RunAfter` does not keep
  what the client sent: backoff (`FailAt`) and a heartbeat rescue (`RequeueStaleAt`) both
  rewrite it, so comparing it would refuse a genuine retry that arrives after the job has
  failed once. A same-key retry with a different `run_after` is therefore treated as a
  duplicate.

  It is deterministic because the decision depends only on the replicated index and the
  command's fields. Two concurrent submits with the same key are ordered by the log, and
  every replica picks the same winner. A leader pre-check couldn't see proposals that are
  still in flight.
- **Decision: a reused key with a different payload is rejected, not silently deduplicated.**
  A mismatch means a client bug (one key used for two logical jobs). Returning the old job
  would quietly drop the new request. Stripe-style APIs reject this case for the same
  reason. The comparison uses the stored job's payload, since the queue never evicts jobs.
- **The handler must return the id from Apply's response** (a new `fsm.SubmitResult{Job,
  Deduplicated}`), not the UUID it generated. A deduplicated retry carries a fresh,
  unused UUID.
- **Persistence:** the key is a field on `pb.Job`, so snapshots carry it for free. SQLite
  gets an `idempotency_key TEXT NOT NULL DEFAULT ''` column written by `Save`/`ReplaceAll`.
  There is no UNIQUE constraint: the FSM enforces uniqueness, and a database constraint
  firing would make `persist` fatal on every node at once. Across failover: if the first
  attempt committed, the new leader's FSM has the key and deduplicates. If it didn't
  commit, the retry creates the job.
- **Client:** new `client.Submit(ctx, payload, runAfter) (id string, deduped bool, err)`
  generates the key **once, before** `c.Call`, so every retry inside the loop reuses it.
  `client.SubmitWithKey` takes a caller-chosen key instead. `cmd/loadtest` uses `Submit`;
  `cmd/chaos` uses `SubmitWithKey`, generating each job's key before the call, because
  its dedup probe needs job 1's key to resubmit it.

## 4. Poison-pill cap

Options compared:

| Option | Pros | Cons |
|---|---|---|
| Reuse `retry_count` | no new state | a crash unrelated to the job (deploy, Phase 3 kills) burns the failure budget and lengthens backoff; changes what `retry_count` means |
| Cap total dispatches by `attempt` | no new state; bounds total executions | mixes failures with crashes; puts policy on the fencing token; ceiling must be above 4 |
| **Separate `rescue_count` (chosen)** | independent budgets, `retry_count`/backoff unchanged, token stays pure, precise reason | one more field/column |

- `Job.rescue_count = 8`, `Job.failure_reason = 9`, and `const MaxRescues = 3` in
  `internal/queue`, exported so the chaos harness can use the same value.
- `RequeueStaleAt`: `RescueCount++`. If it reaches `MaxRescues`, the job becomes
  PERMANENTLY_FAILED with `failure_reason = "abandoned: rescued 3 times with no heartbeat
  (last attempt N)"` and is not requeued. Otherwise it is requeued as today. It is
  deterministic: replicated counter, compile-time constant, and a reason built only from
  replicated values. (Changing `MaxRescues` or the reason's wording is a full-cluster upgrade, like
  `maxRetries`.)
- `FailAt` now stores the worker's reason in `failure_reason` (today it's discarded).
  The reason is truncated to 512 bytes at the handler.
- `applyRequeueStale` returns `{Requeued, Failed []string}`. The coordinator logs
  "job X PERMANENTLY_FAILED: <reason>".

## 5. The delivery guarantee (README and FINDINGS wording)

> **At-least-once execution, at-most-one accepted outcome per attempt, and effectively-once
> effects for effects that go through the effect store.**
> - A job is dispatched until it reaches COMPLETED or PERMANENTLY_FAILED. Executions can
>   overlap (a paused worker may still be running when its job is re-dispatched), so the
>   work can run more than once, but a job is dispatched **at most 6 times**. Every
>   dispatch ends in a completion, a failure or a rescue. A job ends on its 4th failure
>   (`retry_count > maxRetries = 3`) or its 3rd rescue (`MaxRescues = 3`), so the most it
>   can take is 3 failures + 2 rescues + 1 final dispatch.
> - The coordinator accepts a completion or failure only from the job's current attempt.
>   At most one completion is accepted per job, and it is credited to the current lease.
> - An effect written through the effect store is applied **at most once per job, and
>   exactly once for every COMPLETED job**.
> - With an idempotency key, a SubmitJob that is retried creates exactly one job.
>
> **Exactly-once delivery is not achievable.** A worker can finish the work and die before
> its report arrives. The coordinator can't tell that apart from a worker that died before
> doing the work, so it must run the job again. We get effectively-once by making the
> repeat harmless, not by preventing it.
>
> **Limits:** (a) it covers only effects that go through the store, keyed by job id. Logs,
> metrics, the per-execution record and non-idempotent external calls happen once per
> *execution*. (b) PERMANENTLY_FAILED doesn't mean "no effect": a run can apply the effect
> and then die, or a stale run can apply it after the job failed. The store, not the job
> status, says whether the effect happened. (c) Applied ⇏ COMPLETED. The store and the
> coordinator are not committed atomically. (d) The effect must depend only on the job: the
> store keeps whichever execution won, and any winner must be acceptable. (e) A submit
> without a key can still be duplicated, and two such jobs are two effects. (f) Fencing
> doesn't stop a stale worker from *doing* work. It only stops that worker's report from
> counting.

## 6. Verification

**Unit tests** (all run under `go test -race ./...`):
- `internal/queue`: attempt increments on each `PollAt` and survives requeue unchanged;
  stale Complete/Fail/Heartbeat are rejected and leave the job unchanged; a same-attempt
  Complete on a COMPLETED job is OK; the rescue counter and cap; the key index is rebuilt by
  `Import`.
- `internal/fsm` (two FSMs applying the same log, compared with `dumpQueue` +
  `dumpDB` + snapshot bytes, as `TestReplicasConvergeOnIdenticalLog` does):
  - **Phase 1 timeline as a log:** submit, poll (a1), requeue, poll (a2), complete(a1)
    rejected, complete(a2) accepted. Identical across copies.
  - **Submit dedup:** two SUBMIT commands with the same key and different leader UUIDs give
    one job; the second result is `Deduplicated` with the first id; one DB row. A reused key
    with a different payload gives `ErrIdempotencyConflict` and no row. Dedup still works
    after snapshot→restore into a fresh FSM and after replay against an existing DB.
  - **Poison-pill:** `N=3 × {POLL, REQUEUE_STALE}` ends PERMANENTLY_FAILED with
    `rescue_count=3` and the reason; 2 rescues stay PENDING. Identical across both FSM
    copies (queue, DB, snapshot bytes). Mixed failures and rescues keep separate counts.
- `internal/store`: new columns round-trip through Save/UpdateStatus/ReplaceAll; the
  column migration on a database with the old schema.
- `internal/effects`: N goroutines, each with its own `AppliedStore` handle on one file
  (standing in for processes), apply the same job; exactly one wins and all see the same
  winner.
- `internal/client`: `Submit` against a fake coordinator that commits and then returns
  `Unavailable` once. The retry carries the same key, so the fake ends with one job.
- `cmd/chaos`: `TestChecksDetectDuplicates` is updated. Two executions with one applied row
  pass; a COMPLETED job with zero applied rows fails; an ack from a non-final attempt fails
  check 2.

**Live** (the harness signals only exact PIDs from `.pids`, as today):
- `worker-pause` ×5: **all four checks pass**, and the evidence shows the job **executed 2
  times (worker-1 attempt 1, worker-3 attempt 2), applied once** (winner: worker-1's
  execution). The ack goes to worker-3 (attempt 2), and worker-1's completion is logged as
  "attempt 1 superseded".
- `leader-pause` ×3 and `none` ×1: all pass.
- `poison` ×3: job P is PERMANENTLY_FAILED with `rescue_count=3` and a clear reason, 3
  executions and 1 applied effect (reported as limit b), three stale or bad-transition
  completions rejected, every other job COMPLETED, and checks 1–4 pass.

## 7. Stages

Each stage ends with `go build ./... && go vet ./... && go test -race ./...`, plus the live
runs listed for it, then **stops for review**. Each stage is committed separately after review.

**Stage 0: Save this plan** as `docs/FENCING_PLAN.md`, then stop. No code.

**Stage 1a: Fencing in the replicated state (no live run).**
`proto/queue.proto` and `proto/raftcmd.proto` (regenerate with `protoc`, the same
versions as the headers), `internal/queue/queue.go` (attempt in `PollAt`, checks in
`Complete`/`FailAt`/`Heartbeat`, `ErrStaleAttempt`), `internal/fsm` (pass the attempt
through; `EncodeComplete/EncodeFail(id, attempt, …)`), `internal/store/store.go` (an
`ensureColumn` migration helper using `PRAGMA table_info`, plus the `attempt` column), and
their unit tests (the queue fencing tests, the FSM Phase 1 timeline log across two copies,
the store round-trip and migration). Callers in coordinator, worker and cmd/chaos change
only as far as they must to compile, passing the attempt through with no new behaviour.

**Stage 1b: Fencing at the edges, plus the live run.**
`coordinator/main.go` (`attempt == 0` validation, `ErrStaleAttempt` mapping, stale-rejection
logging, the `ready` gate on heartbeats), `worker/main.go` (carry the attempt, `attempt=N`
in log lines, abandon on a rejected heartbeat), `cmd/chaos` (`row.Attempt`, the ack line's
attempt, check 2 strengthened to "from the job's final attempt", and the updated checks
test). Live: worker-pause, plus leader-pause and none. **Expected worker-pause result:**
checks 1, 2 and 4 pass, the ack goes to worker-3 (attempt 2), and worker-1's completion is
logged as superseded. Check 3 (old wording) **still fails** with two success records. That
is this stage's evidence that fencing fixes who gets credit, not the double work.

**Stage 2: Idempotent effects.** `internal/effects/applied.go` (+ test), worker apply
step and the FailJob-on-store-error path, harness check 3 reworded with the executions vs
applied columns. Live: worker-pause ×5 all pass and show "ran twice, applied once";
leader-pause ×3 and none ×1 pass.

**Stage 3: SubmitJob idempotency.** Proto fields, queue key index, `applySubmit` dedup,
`fsm.SubmitResult`, store column, handler returns Apply's id, `client.Submit`, and chaos and
loadtest switched to it. The chaos `submit` step adds a live probe: it resubmits job 1 with
its key (expects the same id with `deduplicated=true`) and then with a different payload
(expects `AlreadyExists`). Check 1's "unexpected job" rule confirms no extra rows. Live:
none, worker-pause and leader-pause pass; a 100-job `cmd/loadtest` run completes 100/100.

**Stage 4: Poison-pill cap and the `poison` scenario.** `rescue_count`,
`failure_reason`, `MaxRescues = 3`, the `applyRequeueStale` result type, store columns,
harness `row` columns (so check 4 compares them too), plus `cmd/chaos/poison.go`. The
scenario takes the first job a worker executes (P) and SIGSTOPs each worker that receives
P until the coordinator logs P PERMANENTLY_FAILED. Then it SIGCONTs them all, through the
same `resumeAll` cleanup path. It sets its own default `--deadline 5m`. Live: poison ×3,
plus worker-pause and leader-pause regression runs.

**Stage 5: Results and docs.** Final runs (worker-pause ×5, leader-pause ×3, poison ×3).
Add a Phase 2 "after" table to FINDINGS.md next to the Phase 1 "before" table, with
executions vs applied counts, and update Known gaps. Add the §5 guarantee to the README
and replace its known limitations. Add a Phase 2 status note under HA_PLAN.md's known
limitations.

## Notes and non-goals

- **Upgrade:** only new proto fields, no new command types. An old binary would ignore
  `attempt` and stop fencing, so mixed-version clusters aren't supported: stop, rebuild and
  start (what start-system.sh and stop-system.sh do). RUNNING jobs from before the upgrade
  have attempt 0. Their old workers are gone, so the watchdog rescues them and the next
  dispatch is attempt 1.
- The per-execution `effects.Record` format is unchanged. The attempt shows up in worker
  logs and in `applied_effects`.
- Out of scope: skipping work when the store already
  shows the effect applied, backoff on rescue, and a long-held leader pause (Phase 3).
