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