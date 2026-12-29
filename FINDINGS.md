# Findings

## Results

| Run | Setup | Completed | Throughput | p50 / p95 / p99 latency |
|---|---|---|---|---|
| Baseline, before fix | 1 coordinator, 4 workers, 500 jobs | 499/500 | 0.8 jobs/sec | 139s / 265s / 276s |
| Baseline, after fix | 1 coordinator, 4 workers, 500 jobs | 500/500 | 1.8 jobs/sec | 137s / 262s / 273s |
| HA failover | 3-node Raft, 4 workers, 500 jobs, leader killed mid-run | 500/500 | 1.7 jobs/sec | n/a |

"Completed" here means finished. The load test counted PERMANENTLY_FAILED jobs as
completed when these runs were made, so 500/500 says that every job finished, not
that every job succeeded. It now reports the two separately: a 100-job run on
2026-12-23 (3 nodes, 4 workers) ended with 100 COMPLETED and 0 PERMANENTLY_FAILED.

Latency is dominated by queue wait: 500 jobs arrive in ~250ms and 4 workers
drain them.

The before-fix figure is low because one job never reached a terminal state.
The load test then waits until its timeout and measures wall time to that
point, which stretched the run and gave 0.8 jobs/sec.

## What limits throughput

With the default jobs, the workers' simulated job time is the limit, not the
coordinator. Each simulated job sleeps 1-3 s (mean 2 s), and 10% of runs fail and
are retried up to 3 times, which is about 1.11 runs per job. Four workers can
therefore finish at most 4 / 2 s / 1.11 = about 1.80 jobs/sec, which matches the
measured 1.8. Everything else adds about 21 ms to a run on 1 node and about 40 ms
on 3 nodes.

Without simulated work the limit is the shared effect store, at about 77 jobs/sec
on 1 node and 41 on 3. The coordinator alone handles much more: at least 3,442
and 497. [Phase 4](#phase-4-throughput) has the measurements.

The HA run's 1.7 is not a sign of what the failover cost. Later 3-node runs with
the same load and nothing killed gave 1.66 to 1.78.

## Bugs found and fixed

**Silent persist failure (SQLITE_BUSY).** Under load, CompleteJob's SQLite write
lost the race for the single write connection. The coordinator logged a warning
and still told the worker "success," so the job stayed RUNNING in the database
forever (1/500 jobs). Fixed with busy_timeout(5000) and by returning an error
instead of success when the write fails. Under Raft the race can't happen,
since all writes go through a single-threaded FSM.Apply.

**CompleteJob erased job history.** It persisted a mostly-empty job record,
resetting retry_count and run_after to 0. Fixed in HA Stage 2: the FSM reads the
real job before writing it.

**Heartbeat reset ran before replay finished.** A new leader becomes leader
before older log entries finish replaying, so resetting heartbeats on promotion
could skip in-flight jobs and let the watchdog wrongly reclaim them. Found
through a flaky test; fixed with raft.Barrier() before the reset. Confirmed in
the failover run: the new leader reset heartbeats for all 4 running jobs.

## Known gaps

The three gaps found during the HA work are closed by Phase 2 (results below,
design in [docs/FENCING_PLAN.md](docs/FENCING_PLAN.md)):

- ~~No worker fencing.~~ Every dispatch gets an attempt number, and a report or
  heartbeat from any attempt but the current one is rejected.
- ~~Heartbeat rescue never counts.~~ Rescues count in `rescue_count`, and the
  third ends the job PERMANENTLY_FAILED with a reason.
- ~~No SubmitJob idempotency.~~ A client key makes a retried submit return the
  original job.

What remains:

- **The work itself can still run more than once.** Fencing stops a stale
  worker's report from counting, not the worker. Only effects written through
  the shared effect store are applied once per job; anything else a job does
  (logs, the per-execution record, a non-idempotent external call) happens once
  per execution.
- **A PERMANENTLY_FAILED job may still have applied its effect.** Seen in every
  poison run below. The effect store, not the job status, says whether the
  effect happened.
- **Submits without a key can still be duplicated.**
- **A requeued job goes to the back of the queue, with no backoff after a
  rescue.** This is why the worker-pause and poison pauses last about 45 s.
- **No mixed-version clusters.** The fencing fields are new proto fields that
  an older binary would ignore, so an upgrade stops the whole cluster first.
- **A worker still gives up on reporting a finished job after 30 s.** An outage
  about that long can lose the report, and the work is done again. See Phase 3
  below.
- **With many busy workers, an effect write can hit the store's 5 s lock limit.**
  With 16 real workers and no simulated work, this happened to 0, 1 and 1 of 3,200
  jobs in three runs on 1 node, and to 10, 4 and 9 of 1,600 on 3 nodes. Each of
  those 25 jobs was reported as failed, retried once and completed. But each such
  retry uses up one of the three retries a job is allowed, although the job did
  nothing wrong. It did not happen with 4 workers, or in the sweep with normal jobs.
- **On a Mac, a power cut could lose an effect already reported as done.** SQLite
  leaves `PRAGMA fullfsync` off by default, and the effect store does not turn it
  on. Its sync then hands the data to the drive, but does not make the drive write
  it out. Raft's log does ask for that, so the job could still be `COMPLETED` with
  its effect missing. Killing a process cannot cause this. It comes from reading the
  code and from the store's own settings; no power cut was tested.

## Phase 1: reproducing the fencing gap (before)

`cmd/chaos` starts a clean cluster with `start-system.sh` (3 coordinators, 3
workers, failure rate 0, 4-6 s jobs), submits 20 jobs, injects one fault, and
checks four invariants once every node has caught up. Each worker writes a
side-effect record per execution (`data/effects/<worker-id>.jsonl`), so the
harness can count how many times each job's work actually ran.

```bash
go run ./cmd/chaos --scenario worker-pause   # SIGSTOP a worker mid-job until its job is reassigned
go run ./cmd/chaos --scenario leader-pause   # SIGSTOP the leader until another node is elected
```

Results, 2026-12-18. Checks: (1) every job ends COMPLETED or
PERMANENTLY_FAILED; (2) at most one accepted completion per job; (3) exactly
one successful side effect per completed job; (4) live nodes' databases
identical.

| Run | 1 | 2 | 3 | 4 | Pause | Duplicated job: acknowledged to |
|---|---|---|---|---|---|---|
| worker-pause 1 | Pass | Pass | **Fail** | Pass | 45.1 s | worker-1 (stale) |
| worker-pause 2 | Pass | Pass | **Fail** | Pass | 45.5 s | worker-1 (stale) |
| worker-pause 3 | Pass | Pass | **Fail** | Pass | 45.6 s | worker-1 (stale) |
| worker-pause 4 | Pass | Pass | **Fail** | Pass | 45.1 s | worker-1 (stale) |
| worker-pause 5 | Pass | Pass | **Fail** | Pass | 45.2 s | worker-1 (stale) |
| leader-pause 1 | Pass | Pass | Pass | Pass | 1.9 s | n/a |
| leader-pause 2 | Pass | Pass | Pass | Pass | 1.8 s | n/a |
| leader-pause 3 | Pass | Pass | Pass | Pass | 2.6 s | n/a |

Every worker-pause run failed check 3 on exactly one job, with two success
records; the other 19 jobs had one each.

### A duplicated job (worker-pause run 1, job `e40efb51`)

Times are seconds since the harness started.

| Time | Event |
|---|---|
| +6.4 s | worker-1 is executing the job; the harness SIGSTOPs it. |
| +17.2 s | The leader's watchdog finds no heartbeat for 10 s+ and requeues the job to PENDING. `retry_count` stays 0. |
| +51.5 s | worker-3 polls and receives the job (`retries=0`). |
| +51.6 s | The harness SIGCONTs worker-1. Its sleep has already elapsed, so it writes its side-effect record and calls CompleteJob at once. The job is RUNNING (under worker-3), so the coordinator accepts it: **worker-1 is credited.** |
| +53, +55 s | worker-3's heartbeats are rejected: `job is not in RUNNING state`. It keeps working. |
| +57.5 s | worker-3 writes its side-effect record, then CompleteJob returns FailedPrecondition and it logs "already resolved by the cluster". |

The two success records for the job:

| Worker | Execution | retry_count |
|---|---|---|
| worker-1 | `c272460a…` | 0 |
| worker-3 | `29807826…` | 0 |

### Observations

- **The stale worker was credited in every run, by construction.** The harness
  resumes the stale worker within 100 ms of the second worker receiving the
  job, while that worker still has 4-6 s of work left. The stale worker's work
  time elapsed while it was stopped, so its completion reaches the coordinator
  first, while the job is RUNNING, and is accepted. Check 2 passes, but it
  credits the wrong worker. This is the fencing gap: CompleteJob carries only a
  job id, so the coordinator cannot tell which attempt is reporting.
- **retry_count cannot tell the two runs apart** (known gap 2). Heartbeat
  rescue does not increment it, so both executions saw 0 in all five runs. It
  is not usable as a fencing token as-is.
- **The second worker ignores rejected heartbeats.** In all five runs its
  heartbeats were rejected as "not in RUNNING state" twice, before it wrote its
  side effect, and it carried on to do the work anyway. The rejection is an
  early signal the worker could act on.
- **Pauses run ~45 s, not 15 s.** The watchdog requeued the job about 11 s
  after the pause, but `RequeueStaleAt` appends to the back of the queue, so
  the job waited behind the remaining jobs before another worker took it.
- **It is always worker-1** because the harness pauses the first worker it
  sees executing, scanning logs in order, and all workers start jobs within
  the same poll.

### Leader-pause

- The old leader stepped down through its leader lease on waking ("failed to
  contact quorum of nodes, stepping down") before acting as leader. Its
  watchdog attempted no requeue: after a ~2 s pause no heartbeat was older
  than 10 s. No stale proposal was made, so Raft's term check was not
  exercised by this control.
- Runs 1 and 2: each worker logged one redirect to node2. Run 3 logged none.
  node1 stepped down with no known leader at 23:56:10.749 and learned node2
  was leader at .755 (6 ms later). Heartbeats that reached it in that window
  got "no leader elected yet" with no address, and the client's path for that
  case rotates to the next node (node2) without logging. All 20 completions
  in run 3 were committed by node2.

## Phase 2: fencing, idempotent effects, submit dedup, rescue cap (after)

Same harness, same cluster (3 coordinators, 3 workers, failure rate 0,
4-6 s jobs, 20 jobs), after the Phase 2 changes. Design:
[docs/FENCING_PLAN.md](docs/FENCING_PLAN.md).

Two checks changed meaning, so they are stated again:

- **Check 2** now also requires the accepted completion to come from the
  job's final attempt. In Phase 1 it passed while crediting the stale worker.
- **Check 3** is now "exactly one *applied* effect per completed job". The
  per-execution record from Phase 1 is unchanged and still written on every
  run. The job's effect is now a separate row in a store shared by all
  workers, keyed by job id, where only the first write lands. Executions and
  applied effects are reported separately.

A new scenario, `poison`, stops every worker that receives one chosen job
until the coordinator gives up on it, then resumes them all.

### Before and after: worker-pause

| | Phase 1 (before, 2026-12-18) | Phase 2 (after, 2026-12-20) |
|---|---|---|
| Runs passing all four checks | 0 of 5 | 5 of 5 |
| Check 3 | Fail 5/5 (two success records) | Pass 5/5 |
| Completion of the duplicated job credited to | worker-1, the stale worker | the worker on attempt 2 |
| Stale worker's CompleteJob | accepted | rejected: "attempt 1 superseded, job is on attempt 2" |
| Executions of the duplicated job | 2 | 2 |
| Effects applied for it | 2 (nothing deduplicated the work) | 1 |
| Can the two runs be told apart? | No: both saw retry_count 0 | Yes: attempt 1 and attempt 2 |

### Results, 2026-12-20

Checks: (1) every job ends COMPLETED or PERMANENTLY_FAILED; (2) at most one
accepted completion per job, from its final attempt; (3) exactly one applied
effect per completed job; (4) live nodes' databases identical. Executions and
applied effects are totals for the run.

| Run | 1 | 2 | 3 | 4 | Pause | Executions | Applied | Completion credited to | Effect applied by |
|---|---|---|---|---|---|---|---|---|---|
| worker-pause 1 | Pass | Pass | Pass | Pass | 46.0 s | 21 | 20 | worker-3, attempt 2 | worker-1, attempt 1 |
| worker-pause 2 | Pass | Pass | Pass | Pass | 46.8 s | 21 | 20 | worker-3, attempt 2 | worker-1, attempt 1 |
| worker-pause 3 | Pass | Pass | Pass | Pass | 44.9 s | 21 | 20 | worker-3, attempt 2 | worker-1, attempt 1 |
| worker-pause 4 | Pass | Pass | Pass | Pass | 47.8 s | 21 | 20 | worker-3, attempt 2 | worker-1, attempt 1 |
| worker-pause 5 | Pass | Pass | Pass | Pass | 45.3 s | 21 | 20 | worker-3, attempt 2 | worker-1, attempt 1 |
| leader-pause 1 | Pass | Pass | Pass | Pass | 2.6 s | 20 | 20 | n/a | n/a |
| leader-pause 2 | Pass | Pass | Pass | Pass | 1.7 s | 20 | 20 | n/a | n/a |
| leader-pause 3 | Pass | Pass | Pass | Pass | 1.9 s | 20 | 20 | n/a | n/a |
| poison 1 | Pass | Pass | Pass | Pass | 76.0 s | 22 | 20 | none (PERMANENTLY_FAILED) | attempt 3 |
| poison 2 | Pass | Pass | Pass | Pass | 75.9 s | 22 | 20 | none (PERMANENTLY_FAILED) | attempt 1 |
| poison 3 | Pass | Pass | Pass | Pass | 76.0 s | 22 | 20 | none (PERMANENTLY_FAILED) | attempt 1 |

"Pause" is how long the stopped worker was held (worker-pause), the time until
another node was elected (leader-pause), or the time from the start of the run
until the coordinator gave up on the poison job (poison). The last two columns
are for the job the fault hit.

Every run in every scenario also passed a live submit-dedup probe: job 1
resubmitted with its own key came back as the same job, marked deduplicated,
and the same key with a different payload was refused with ALREADY_EXISTS. A
100-job load test (3 nodes, 4 workers, default 10% failure rate) completed
100/100 at 1.8 jobs/sec, the same as the baseline.

### Observations

- **Ran twice, applied once.** In every worker-pause run the duplicated job
  has two execution records and one applied effect. The coordinator credited
  the worker holding attempt 2, and the stale worker's report was rejected.
- **The stale worker's effect is the one that lands, every time.** It is
  resumed after its work time has already passed, so it writes before the
  current worker finishes. This is the timeline where a fencing-token check
  at the destination would not help: the older token arrives first, with no
  newer one to compare it to, and is accepted; then the newer one arrives and
  is accepted too. Keying the effect by job id is what makes the second write
  a no-op.
- **The rejection and the resume arrive together.** The stale worker's first
  heartbeat after SIGCONT is rejected as stale in the same instant its work
  timer fires. The worker only abandons a job if the rejection arrives while
  the work is still in progress, judged by the clock, so a late rejection
  cannot make the execution count depend on goroutine scheduling.
- **The rescue cap ends a poison pill, and limit (b) shows up live.** In each
  poison run the job was dispatched 3 times, reclaimed 3 times, and marked
  PERMANENTLY_FAILED with reason "abandoned: 3 workers stopped heartbeating
  (last attempt 3)". Once resumed, all three workers finished it: 3 execution
  records, 1 applied effect, all three reports refused. So the job is
  PERMANENTLY_FAILED and its effect was applied. Which attempt's effect lands
  varies, because all three resume together.
- **Leader-pause is still a control.** In each run, the only line any worker
  logged about the failover was one heartbeat redirect to the new leader. No
  worker lost a lease, and no heartbeat was turned away while the new leader
  caught up with the log.

## Phase 3: kills, restarts and quorum loss

The harness now also kills and restarts processes, and has a fifth check: every
rescue must match exactly one fault the harness caused. All 19 recorded runs,
made on 2026-12-21, passed every check. The runs, their numbers and their limits
are in [docs/CHAOS_RESULTS.md](docs/CHAOS_RESULTS.md). Six more runs, made on
2026-12-23 after the fix below, are described here only.

### The client's retry limit counted tries, not time (fixed)

**What happened.** A worker finished a job, but gave up on reporting it while the
cluster was still recovering. If the report never committed, the job was rescued
and its work was done again.

**Cause.** `internal/client` allowed 12 tries per call. The worker gives
`CompleteJob` 30 s, but the tries could run out long before that. Every answer
used one up, including a redirect. After a leader dies, a node that has not
noticed yet still redirects to it, so one round of "redirected to node1, node1
refuses the connection" cost two tries, and only the second one waited.

**Evidence, before the fix.** It happened to one worker in each of the three recorded
`leader-kills` runs, where the five kills all fell within 10 s:

| Run | Job | Tries that got a redirect | Tries that failed or found no leader | Gave up after | Result |
|---|---|---|---|---|---|
| 1 | `93ef0ae3` | 4 | 8 | 12 s | Rescued, ran twice, effect applied once |
| 2 | `e3c094f2` | 5 | 7 | 10 s | `COMPLETED`, no rescue |
| 3 | `b3f37ad2` | 5 | 7 | 11 s | Rescued, ran twice, effect applied once |

- In runs 1 and 2 the 12th try was a redirect to the live leader, with no try
  left to use it.
- In run 2 the 4th try had committed, but the leader was killed before it could
  answer. The job was `COMPLETED`, and the worker never found out.
- The times come from log lines with 1 s resolution.

**Effect.** No job was lost and no effect was applied twice. The cost is a rescue
and a repeat of the work. A rescue also counts toward the limit of three, so in
principle this could help push a healthy job over it. That was not seen.

In `quorum-loss` the same limit was reached after about 17 s, and all four jobs in
flight were rescued in each run. That outage lasts about as long as the 30 s
limit, so limiting by time only might not be enough there.

**Fix.** A call with a deadline now retries until the deadline, however many tries
that takes. A call without one (`PollJob`, `SendHeartbeat`) still stops at 12.
With no try limit, redirects must not become a busy loop, so no address is tried
twice in one call without a wait in between. That covers two nodes naming each
other, and a node naming itself.

**After the fix.** Three `leader-kills` and three `quorum-loss` runs, made on
2026-12-23 with the same flags as before. All six passed every check.

| Run | Reports that needed a retry | Most tries | Reports past 12 tries | Reports given up | Rescues |
|---|---|---|---|---|---|
| leader-kills 1 | 12 | 7 | 0 | 0 | 0 |
| leader-kills 2 | 7 | 13 | 1 | 0 | 1 lost poll reply |
| leader-kills 3 | 7 | 13 | 1 | 0 | 0 |
| quorum-loss 1 | 4 | 19 | 4 | 2 | 2 lost reports |
| quorum-loss 2 | 4 | 19 | 4 | 2 | 2 lost reports |
| quorum-loss 3 | 4 | 19 | 4 | 4 | 4 lost reports |

- **`leader-kills`: no report was given up.** The fix was needed in two of the
  three runs. In each, one report (`057cc22e` in run 2, `ea09c434` in run 3) got
  nowhere in 12 tries and was accepted on the 13th, 11 s and 10 s after it began.
  The old limit would have ended both. Run 1 never came near 12 tries, so it says nothing
  about the fix.
- **`quorum-loss`: better, not solved.** Before, all 12 reports in flight were
  given up after 17 s. Now 4 of the 12 were accepted, on the 19th try after 29 s,
  and 8 were given up at 30 s. The leader came back at almost the same moment as
  the limit. Those 8 jobs were rescued, their work ran twice, and each effect was
  applied once.
- **The rescue in `leader-kills` 2 is a different problem.** A leader died after
  committing a dispatch of job `e8cd412e` and before answering, so no worker
  received it. The job waited to be rescued, and ran once. No recorded Phase 3 run
  had produced this case. The fix does not affect it.
- **The new wait after a redirect never happened in these runs.** No node named
  itself, and no two named each other. Only unit tests cover that rule.
- Three runs of each scenario show that the limit no longer cuts these reports
  short. They do not measure how often a report is lost.

## Phase 4: throughput

Three questions: how throughput grows with workers, what the coordinator can do
when workers are not the limit, and what limits a whole job. Measured on
2026-12-27 and 2026-12-28, three runs per setup, each on a new cluster. Throughput
is jobs divided by wall-clock time.

```bash
scripts/sweep.sh OUTDIR            # about 1 hour 40 minutes
scripts/ceiling.sh OUTDIR          # about 1 hour
scripts/store.sh flushers OUTDIR   # about 1 minute; "pause" for the other test
MODES=store CONCURRENCY="1 4 8 16" scripts/ceiling.sh OUTDIR   # the store alone, 90 s
```

### Worker sweep

The load test with 500 normal jobs (1-3 s of simulated work, 10% of runs fail).

| Nodes | Workers | Round | COMPLETED | Wall-clock | Jobs/sec | p50 / p95 / p99 latency |
|---|---|---|---|---|---|---|
| 1 | 2 | 1 | 500/500 | 549.6 s | 0.91 | 277 / 522 / 545 s |
| 1 | 2 | 2 | 500/500 | 568.7 s | 0.88 | 274 / 535 / 558 s |
| 1 | 2 | 3 | 500/500 | 562.1 s | 0.89 | 282 / 533 / 554 s |
| **1** | **2** | **median** | | **562.1 s** | **0.89** | **277 / 533 / 554 s** |
| 3 | 2 | 1 | 500/500 | 567.4 s | 0.88 | 285 / 536 / 559 s |
| 3 | 2 | 2 | 500/500 | 572.5 s | 0.87 | 281 / 543 / 566 s |
| 3 | 2 | 3 | 500/500 | 576.0 s | 0.87 | 284 / 546 / 569 s |
| **3** | **2** | **median** | | **572.5 s** | **0.87** | **284 / 543 / 566 s** |
| 1 | 4 | 1 | 500/500 | 275.8 s | 1.81 | 138 / 263 / 273 s |
| 1 | 4 | 2 | 500/500 | 283.5 s | 1.76 | 140 / 266 / 278 s |
| 1 | 4 | 3 | 499/500 | 292.4 s | 1.71 | 140 / 265 / 277 s |
| **1** | **4** | **median** | | **283.5 s** | **1.76** | **140 / 265 / 277 s** |
| 3 | 4 | 1 | 500/500 | 288.8 s | 1.73 | 139 / 263 / 274 s |
| 3 | 4 | 2 | 500/500 | 280.4 s | 1.78 | 139 / 265 / 274 s |
| 3 | 4 | 3 | 500/500 | 300.6 s | 1.66 | 149 / 275 / 288 s |
| **3** | **4** | **median** | | **288.8 s** | **1.73** | **139 / 265 / 274 s** |
| 1 | 8 | 1 | 500/500 | 143.2 s | 3.49 | 70 / 135 / 140 s |
| 1 | 8 | 2 | 500/500 | 156.0 s | 3.21 | 74 / 138 / 145 s |
| 1 | 8 | 3 | 500/500 | 143.7 s | 3.48 | 70 / 133 / 139 s |
| **1** | **8** | **median** | | **143.7 s** | **3.48** | **70 / 135 / 140 s** |
| 3 | 8 | 1 | 500/500 | 158.9 s | 3.15 | 73 / 139 / 147 s |
| 3 | 8 | 2 | 500/500 | 146.4 s | 3.41 | 71 / 137 / 144 s |
| 3 | 8 | 3 | 500/500 | 157.2 s | 3.18 | 72 / 138 / 145 s |
| **3** | **8** | **median** | | **157.2 s** | **3.18** | **72 / 138 / 145 s** |

The one job missing from 500/500 ended `PERMANENTLY_FAILED` after four simulated
failures.

- **Throughput doubles with the workers.** On 1 node the medians are 0.89, 1.76 and
  3.48, close to the 0.90, 1.80 and 3.60 that the simulated work allows.
- **1 against 3 nodes: no difference detected at 2 and 4 workers.** The medians are
  0.016 and 0.033 jobs/sec apart, and runs of a single setup spread over up to 0.031
  and 0.120. At 8 workers the medians are 0.30 apart, just over the spread within
  each setup (0.29 and 0.27), but the two ranges overlap. Three runs do not settle
  that one.
- **Much of the spread at 8 workers comes from the end of a run.** Once nothing is
  left that can start, workers idle until the last jobs and retries finish. In both
  setups the slowest run is the one where workers idled the most.

**Overhead per job run.** From the worker logs: the time between one job arriving
and the next, minus the simulated work, for each worker until it first found the
queue empty.

| Workers | 1 node, each round | 3 nodes, each round | Largest possible rounding error |
|---|---|---|---|
| 2 | 24, 21, 21 ms | 45, 44, 33 ms | 4 ms |
| 4 | 29, 20, 21 ms | 38, 44, 37 ms | 7 ms |
| 8 | 29, 23, 11 ms | 49, 43, 38 ms | 15 ms |

Three nodes cost about 20 ms more per run. That is about 1% of a 2 s job, too
little to show in throughput. The log times have 1 s resolution. The error stays
small because each worker's times are only rounded at the first and last job of a
long series.

### The coordinator alone

`cmd/ceiling` submits every job first, then starts a number of pollers together.
Each only calls `PollJob` and `CompleteJob` until the queue is empty. Times are
medians of the three runs.

1 node:

| Pollers | Jobs/sec, each round | Median | PollJob p50 / p99 (ms) | CompleteJob p50 / p99 (ms) |
|---|---|---|---|---|
| 1 | 106, 89, 111 | **106** | 4.9 / 7.3 | 4.9 / 7.6 |
| 4 | 144, 183, 152 | **152** | 12.9 / 20.0 | 12.9 / 20.0 |
| 8 | 353, 379, 379 | **379** (+149%) | 10.5 / 19.0 | 10.4 / 18.8 |
| 16 | 704, 702, 648 | **702** (+85%) | 11.2 / 20.3 | 11.1 / 20.2 |
| 32 | 1330, 1193, 975 | **1193** (+70%) | 13.0 / 22.5 | 12.9 / 22.5 |
| 64 | 1848, 2642, 2415 | **2415** (+102%) | 13.0 / 24.0 | 12.9 / 23.6 |
| 128 | 3442, 3395, 3485 | **3442** (+42%) | 18.0 / 33.2 | 17.8 / 32.5 |

3 nodes:

| Pollers | Jobs/sec, each round | Median | PollJob p50 / p99 (ms) | CompleteJob p50 / p99 (ms) |
|---|---|---|---|---|
| 1 | 37, 35, 37 | **37** | 13.9 / 20.6 | 13.8 / 20.9 |
| 4 | 49, 54, 54 | **54** | 37.1 / 59.0 | 37.1 / 58.9 |
| 8 | 96, 96, 95 | **96** (+79%) | 41.8 / 62.2 | 41.6 / 62.2 |
| 16 | 166, 153, 160 | **160** (+67%) | 49.9 / 74.2 | 49.8 / 73.9 |
| 32 | 206, 246, 269 | **246** (+54%) | 64.5 / 100.1 | 64.2 / 100.3 |
| 64 | 361, 301, 363 | **361** (+47%) | 87.0 / 157.9 | 85.3 / 158.0 |
| 128 | 428, 511, 497 | **497** (+38%) | 116.9 / 267.8 | 121.2 / 269.0 |

- **At least 3,442 jobs/sec on 1 node and at least 497 on 3.** Both were still
  rising at 128 pollers, by 42% and 38%, so these are not ceilings.
- **The measuring tool was not the limit.** It used at most 0.9 of the laptop's 10
  cores, and no coordinator used more than 1.8.
- **From 1 to 4 pollers on 1 node, throughput barely rose:** 106 to 152 jobs/sec.
  From there it rose steadily. The cause is not known.
- **Raft snapshots were suspected of slowing the coordinator. These runs do not show
  it.** In the 17 runs with enough time on both sides of a leader's snapshot
  (coordinator alone and whole job), the rate afterwards was between 11% lower and
  22% higher, with a median change of -1%. Using only the time before snapshots
  gives the same verdicts.

### The whole job

The same, but each poller also does a worker's two writes between the calls: its
execution record and the shared effect store. This is `cmd/ceiling`'s full mode.

| Nodes | Pollers | Jobs/sec, each round | Median | PollJob p50 / p99 (ms) | Record file p50 / p99 (ms) | Effect store p50 / p99 (ms) | Effect store mean (ms) | CompleteJob p50 / p99 (ms) |
|---|---|---|---|---|---|---|---|---|
| 1 | 1 | 68.9, 56.8, 66.9 | **66.9** | 5.0 / 7.7 | 2.8 / 4.0 | 0.9 / 1.7 | 0.9 | 6.4 / 7.5 |
| 1 | 4 | 80.8, 73.4, 75.2 | **75.2** | 13.7 / 27.1 | 4.0 / 10.5 | 13.0 / 140.3 | 21.7 | 12.0 / 26.7 |
| 1 | 8 | 77.8, 74.2, 76.9 | **76.9** | 14.6 / 30.2 | 4.7 / 11.1 | 19.4 / 1049.7 | 70.8 | 12.5 / 28.2 |
| 1 | 16, 32, 64 | all 9 runs hit the store's 5 s lock limit | none | | | | | |
| 3 | 1 | 28.5, 27.7, 29.4 | **28.5** | 15.6 / 19.8 | 4.0 / 6.0 | 0.9 / 1.9 | 0.9 | 14.6 / 19.4 |
| 3 | 4 | 40.8, 40.7, 40.0 | **40.7** | 29.1 / 51.2 | 8.2 / 14.2 | 24.4 / 122.0 | 30.9 | 28.8 / 47.4 |
| 3 | 8 | 38.7, 38.9, 38.3 | **38.7** | 30.6 / 56.1 | 8.4 / 14.6 | 36.5 / 1670.4 | 135.5 | 30.9 / 53.7 |
| 3 | 16, 32, 64 | all 9 runs hit the store's 5 s lock limit | none | | | | | |

- **The limit is about 77 jobs/sec on 1 node and 41 on 3,** reached at 4 pollers.
- **The limit is in the effect store step.** With 8 pollers on 1 node, the
  coordinator alone does 379 jobs/sec and the whole job 77. From 4 to 8 pollers the
  effect store's mean time grows from 22 to 71 ms, and the other steps barely
  change. On 3 nodes it grows from 31 to 136 ms.
- **From 16 pollers up, no run finished.** One poller always waited more than 5 s for
  the store's lock.

Real workers agree, using the load test with no simulated work and no failures:

| Nodes | Workers | Real workers, each round (jobs/sec) | Median | Full mode, same number of pollers | Effect writes that hit the 5 s limit |
|---|---|---|---|---|---|
| 1 | 4 | 80.5, 74.4, 78.1 | **78.1** | 75.2 (workers +3.9%) | 0, 0, 0 |
| 1 | 16 | 82.2, 77.6, 74.1 | **77.6** | none: every run timed out | 0, 1, 1 |
| 3 | 4 | 36.9, 35.0, 36.5 | **36.5** | 40.7 (workers -10.3%) | 0, 0, 0 |
| 3 | 16 | 30.0, 30.4, 32.0 | **30.4** | none: every run timed out | 10, 4, 9 |

### Why the effect store is slow

Alone, with one writer, the store applies about 2,500 effects per second. So its own
speed is not the limit. Two explanations were tested, without a cluster.

**A busy disk.** One writer, so nobody waits for the lock, while goroutines append
to their own files and flush them to the disk without a break:

| Flushers | Effects/sec | Effect step p50 | Mean | p99 | Flushes/sec by each flusher, all rounds |
|---|---|---|---|---|---|
| 0 | 2545.4 | 0.4 ms | 0.4 ms | 0.6 ms | none |
| 1 | 300.3 | 3.6 ms | 3.3 ms | 7.6 ms | 279-364 |
| 2 | 54.4 | 17.9 ms | 18.4 ms | 29.0 ms | 172-178 |
| 4 | 32.9 | 30.6 ms | 30.4 ms | 46.8 ms | 106-120 |

**Writers asleep while the lock is free.** Several writers with nothing else using
the disk, each pausing about as long as a poller's other steps take. A writer that
finds the lock taken sleeps before it tries again, so the lock can go unused:

| Writers | Average pause | Effects/sec, each round | Median | If waiting cost nothing | Full mode, 1 node | Effect step mean | Full mode's mean |
|---|---|---|---|---|---|---|---|
| 4 | 32.2 ms | 116.4, 116.2, 115.0 | **116.2** | 123 | 75.2 | 2.2 ms | 21.7 ms |
| 8 | 33.5 ms | 217.6, 220.2, 218.0 | **218.0** | 236 | 76.9 | 3.1 ms | 70.8 ms |

- **The evidence points to the busy disk.** It makes a write up to about 80 times
  slower with nobody waiting for the lock. In full mode the step's p50 with 4
  pollers, 13.0 ms on 1 node and 24.4 ms on 3, is inside that range.
- **Sleeping writers alone do not explain it.** With a quiet disk, waiting for the
  lock cost 5% and 8%, and throughput was well above full mode's.
- **It fits the limits.** Only one effect is applied at a time, so 77 and 41
  jobs/sec are one effect every 13.0 and 24.6 ms. Three nodes also flush their logs
  to the same disk, where one node flushes one.

**Not known:**

- How much the sleeping adds when the disk is busy. The two were not tested
  together. Slower writes mean longer waits, so it probably adds something.
- Whether the flushers match full mode's disk load. They flush without a break, and
  Raft's own flushes were not counted. The test shows that a busy disk can slow the
  store this much, not that full mode's disk is exactly that busy.
- Why flushing one file slows a write to another.

The 5 s lock timeouts need neither Raft nor a busy disk. With 4, 8 or 16 writers
using only the store and never pausing, all nine runs hit the limit, because one or
two writers took nearly all the turns.

### Limits of these measurements

- One laptop (Apple M2 Pro, 10 cores). All nodes, the workers and the measuring tool
  share it, and one disk. Three nodes on three machines would not share a disk, so
  the gap between 1 and 3 nodes could be very different.
- Simulated work, and an "effect" that is a row in a local SQLite file.
- Three runs per setup. The same setup sometimes varied a lot: 1,848 to 2,642
  jobs/sec with 64 pollers on 1 node.
- The pollers send no heartbeats and do nothing between jobs, so the coordinator's
  figures are for dispatching and completing jobs only.
