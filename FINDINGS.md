# Findings

## Results

| Run | Setup | Completed | Throughput | p50 / p95 / p99 latency |
|---|---|---|---|---|
| Baseline, before fix | 1 coordinator, 4 workers, 500 jobs | 499/500 | 0.8 jobs/sec | 139s / 265s / 276s |
| Baseline, after fix | 1 coordinator, 4 workers, 500 jobs | 500/500 | 1.8 jobs/sec | 137s / 262s / 273s |
| HA failover | 3-node Raft, 4 workers, 500 jobs, leader killed mid-run | 500/500 | 1.7 jobs/sec | n/a |

Latency is dominated by queue wait: 500 jobs arrive in ~250ms and 4 workers
drain them.

The before-fix figure is low because one job never reached a terminal state.
The load test then waits until its timeout and measures wall time to that
point, which stretched the run and gave 0.8 jobs/sec.

## What limits throughput

Throughput at this load is bounded by the workers' simulated job time, not by
the coordinator. Each simulated job sleeps 1-3 s (mean 2 s), and 10% of runs
fail and are retried up to 3 times, which is about 1.11 runs per job. Four
workers can therefore finish at most 4 / 2 s / 1.11 = about 1.80 jobs/sec,
which matches the measured 1.8. Raft and SQLite add milliseconds per job, so
they don't show at this load. The HA run's 1.7 fits the pause during the
failover. The coordinator's own throughput ceiling has not been measured yet.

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

- No worker fencing: after failover, a stale worker can complete a job that
  was reassigned.
- Heartbeat rescue never increments retry_count, so a job that crashes every
  worker could loop forever.
- No SubmitJob idempotency: a retried submit can create a duplicate.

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
