# Distributed Job Queue

[![CI](https://github.com/krishsrgmp/distributed-job-queue/actions/workflows/ci.yml/badge.svg)](https://github.com/krishsrgmp/distributed-job-queue/actions/workflows/ci.yml)

A job queue written in Go. Clients submit jobs to a coordinator over gRPC, and workers poll for jobs, run them, and report back. Failed jobs retry with exponential backoff, and jobs whose worker goes silent are reclaimed by a heartbeat watchdog. The coordinator normally runs as a 3-node [hashicorp/raft](https://github.com/hashicorp/raft) cluster, so the queue keeps dispatching when one node dies. Each node mirrors the replicated state into its own SQLite database. In a 500-job test where the leader was killed mid-run, all 500 jobs finished and the three databases were byte-identical. A chaos harness pauses, kills and restarts workers and coordinators to check that a reclaimed worker's late report is rejected, a job's effect is applied once even when its work runs twice, a job that kills every worker ends instead of looping, and the cluster refuses writes without a quorum and recovers afterwards.

## Architecture

```mermaid
flowchart LR
    C[Client / loadtest] -->|SubmitJob| L
    W1[Worker 1] <-->|PollJob, CompleteJob,<br/>FailJob, SendHeartbeat| L
    W2[Worker 2..N] <-->|same four RPCs| L

    subgraph Cluster[3-node Raft cluster]
        L[Leader<br/>gRPC + FSM + SQLite]
        F1[Follower<br/>FSM + SQLite]
        F2[Follower<br/>FSM + SQLite]
        L -- replicated log --> F1
        L -- replicated log --> F2
    end

    F1 -. NotLeader + leader address .-> W1
```

**Coordinator.** Every node runs the same binary and holds an in-memory queue plus its own SQLite file. Only the leader serves gRPC. A follower answers with a `NotLeader` error carrying the leader's gRPC address, and the client library reconnects and retries.

**Writes go through Raft.** `SubmitJob`, `PollJob`, `CompleteJob`, `FailJob` and the watchdog's requeue are encoded as commands and proposed to the Raft log. Once a command commits, every node's FSM applies it to its in-memory queue and then writes SQLite, synchronously, before `Apply` returns. The leader resolves everything non-deterministic (job IDs, timestamps) before proposing, so every node reaches the same state. Decisions that depend on replicated state, such as whether a report comes from a superseded attempt or whether a submit repeats an earlier key, are made inside `Apply`, so every node makes them the same way.

**Heartbeats are not replicated.** `SendHeartbeat` updates leader-local memory only. After an election, the new leader waits for the log to finish replaying (`raft.Barrier`), then gives every running job a fresh heartbeat window.

**Workers.** Each worker loops: poll, simulate 1-3 s of work, report success or failure (10% of runs fail by design), and send a heartbeat every 2 s while running. A job that has gone 10 s without a heartbeat is requeued by the leader's watchdog.

**Fencing.** Every dispatch increments the job's `attempt` number, and `PollJob` returns it. `CompleteJob`, `FailJob` and `SendHeartbeat` carry it back, and the coordinator accepts them only while the job is still running on that attempt. A worker whose heartbeat is rejected while the work is still running stops and drops the job; work that has already finished is reported anyway, and the coordinator rejects that report.

**Effects.** A successful run applies the job's effect through a store shared by all workers, keyed by job ID, where only the first write lands. Each run also writes its own execution record, which is not deduplicated, so the harness can see every time the work ran.

**Job lifecycle.** `PENDING`, `RUNNING`, then `COMPLETED`. A failed run goes back to `PENDING` with a delay of 2^n seconds (n is the retry count). After 3 retries the job becomes `PERMANENTLY_FAILED`. A job reclaimed by the watchdog goes back to `PENDING` without using a retry, but those rescues have their own limit: the third makes the job `PERMANENTLY_FAILED`, with a reason.

| Path | Purpose |
|---|---|
| `coordinator/` | gRPC server, leader interceptor, watchdog |
| `worker/` | Polling worker with simulated jobs |
| `internal/queue/` | In-memory queue and state machine for jobs |
| `internal/fsm/` | Raft FSM wrapping the queue and the SQLite store |
| `internal/cluster/` | Raft node setup and `--peers` parsing |
| `internal/client/` | Leader-tracking gRPC client and idempotent `Submit`, used by workers, the load test and the harness |
| `internal/effects/` | Per-execution records and the shared first-write-wins effect store |
| `internal/store/` | SQLite persistence |
| `cmd/loadtest/` | Submits jobs and watches every node's database |
| `cmd/chaos/` | Chaos harness: starts a cluster, injects faults, checks invariants |
| `cmd/ceiling/` | Measures the coordinator and the effect store without simulated work |
| `scripts/` | The repeated throughput runs |
| `proto/` | gRPC and Raft command definitions |

## How to run it

Requires Go 1.26 or newer (see `go.mod`). SQLite is a pure-Go driver, so no C toolchain is needed.

```bash
go build ./...
```

Start a 3-node cluster plus 4 workers (the argument is the worker count, default 3):

```bash
./start-system.sh 4
```

This builds `bin/coordinator` and `bin/worker`, starts three coordinators on `127.0.0.1:50051-50053` (Raft on `51051-51053`), waits for a leader, then starts the workers. Logs go to `logs/`, per-node data to `data/nodeN/`, and every PID to `.pids`.

`NODES=1 ./start-system.sh 4` starts a 1-node cluster instead, to compare against. It survives no failure. A cluster keeps the size it was created with, so delete `data/` before changing it.

Run the load test from the repository root:

```bash
go run ./cmd/loadtest --jobs 500 --timeout 10m
```

The default `--timeout` is 60 s, which is too short for 500 jobs at about 1.8 jobs/sec (a run takes roughly 280 s). The tool submits the jobs, watches every node's `jobs.db` file, and prints throughput and latency percentiles when every job reaches a terminal state. For a 1-node cluster, add `--coordinators 127.0.0.1:50051 --db data/node1/jobs.db`.

`scripts/sweep.sh`, `scripts/ceiling.sh` and `scripts/store.sh` repeat the throughput measurements below. The first two start their own clusters and wipe `data/` and `logs/`.

To test failover, kill the leader's PID (find it in `logs/coordinator-*.log`, where the leader logs "became leader", and in `.pids`) while the load test runs. Kill by exact PID, not by pattern.

Stop everything:

```bash
./stop-system.sh
```

It kills only the PIDs recorded in `.pids`, and only if each is still running one of this project's binaries. Use `go test -race ./...` to run the unit tests.

### Chaos testing

With no cluster running (the harness starts its own, and wipes `data/` and `logs/` first):

```bash
go run ./cmd/chaos --scenario worker-kill
```

`--scenario` takes any name below. The harness kills and pauses only processes it started, by exact PID.

Each run makes five checks:

1. Every job ends `COMPLETED` or `PERMANENTLY_FAILED`.
2. At most one completion is accepted per job, and only from its final attempt.
3. Every completed job has exactly one applied effect.
4. All three nodes are live at the end, and their databases hold identical rows.
5. Every rescue (a job taken back because its heartbeats stopped) matches exactly one fault the harness caused.

A run also fails if a process died without the harness killing it, and most scenarios add checks of their own.

**Pausing processes:**

- **Worker-pause** stops a worker mid-job until its job is reclaimed and handed to another worker, then resumes it. The job's work runs twice, the late worker's report is rejected, and the effect is applied once.
- **Leader-pause** stops the leader until another node is elected. It is a control. `--leader-hold 15s` keeps it stopped for longer, so that it wakes up believing it still leads and that every job is abandoned.
- **Poison** stops every worker that receives one chosen job, so the job is reclaimed three times and ends `PERMANENTLY_FAILED`. The held workers then finish it late, which shows a failed job's effect can still have been applied.

**Killing and restarting processes:**

- **Worker-kill** kills a random worker every 10 s on average and starts a replacement. `--kill-every` sets the interval, and `--seed` repeats the same kill times and slots.
- **Leader-kills** kills the leader five times, restarting it and proving that all nodes caught up before the next kill.
- **Follower-kill** kills a follower that has taken a snapshot, and restarts it 20 s later from that snapshot.
- **Quorum-loss** kills both followers for 30 s. The remaining node must acknowledge no write, and writes must resume when one follower returns.
- **Failover-time** kills the leader 20 times (`--trials`) and measures the time to the next acknowledged write.

`--jobs`, `--workers`, `--work-min`, `--work-max` and `--deadline` override a scenario's defaults. `go run ./cmd/chaos --help` lists every flag. The worker-kill and follower-kill scenarios take about 5 minutes each.

Results are in [docs/CHAOS_RESULTS.md](docs/CHAOS_RESULTS.md) for the kill scenarios and the held leader-pause, and in [FINDINGS.md](FINDINGS.md) for the rest, before and after the fixes.

## Results and bugs found

| Run | Setup | Completed | Throughput |
|---|---|---|---|
| Baseline, before fix | 1 coordinator, 4 workers, 500 jobs | 499/500 | 0.8 jobs/sec |
| Baseline, after fix | 1 coordinator, 4 workers, 500 jobs | 500/500 | 1.8 jobs/sec |
| HA failover | 3-node Raft, 4 workers, 500 jobs, leader killed mid-run | 500/500 | 1.7 jobs/sec |

"Completed" here means finished. The load test counted `PERMANENTLY_FAILED` jobs as completed when these runs were made, so 500/500 says that every job finished, not that every job succeeded. It now reports the two separately.

The before-fix figure is low because the load test waited on the stuck job until its timeout, not because the fix made the system faster.

After the failover run, the three nodes' databases were byte-identical.

The chaos harness, before and after fencing and idempotent effects (20 jobs, 3 workers):

| Scenario | Before | After |
|---|---|---|
| Worker-pause | 0 of 5 runs pass: the stale worker is credited and the effect is applied twice | 5 of 5 pass: the job runs twice, the effect is applied once, and the worker on the current attempt is credited |
| Leader-pause | 3 of 3 pass | 3 of 3 pass |
| Poison | (no rescue limit) | 3 of 3 pass: the job ends `PERMANENTLY_FAILED` after 3 rescues |

The kill scenarios and the held leader-pause, on one machine with simulated work. All 19 recorded runs passed every check:

| Scenario | Runs | In these runs |
|---|---|---|
| Worker-kill, every 10 s | 3 | 72 workers killed, 69 rescues, 1,500 of 1,500 jobs completed |
| Worker-kill, every 5 s | 3 | 165 workers killed, 1,499 of 1,500 jobs completed. The other lost its worker to a kill three times and hit the rescue limit |
| Leader-kills | 3 | 15 leaders killed, every job completed |
| Follower-kill | 3 | The follower restored 600 jobs from its snapshot and caught up within 1.1 s of restarting |
| Quorum-loss | 3 | No write acknowledged during the 30 s outage. Writes resumed 0.8-1.1 s after one follower restarted |
| Leader-pause, `--leader-hold 15s` | 3 | In two runs the old leader woke and tried to requeue jobs, and was refused. In the third it did not try |
| Failover-time | 1 (20 trials) | Min 1.312 s, median 2.016 s, max 2.781 s from the kill to the next acknowledged write |

After a fix to the client's retry limit, three more runs each of leader-kills and quorum-loss passed every check:

| Scenario | Finished jobs whose report was given up, before | After |
|---|---|---|
| Leader-kills | 1 in each of 3 runs, after 10-12 s | None in 3 runs. Two reports were accepted on the 13th try, past the old limit of 12 |
| Quorum-loss | 4 in each of 3 runs, after 17 s | 2, 2 and 4, after 30 s. The outage lasts about as long as the time a worker keeps trying |

Every completed job had exactly one applied effect, including those whose work ran twice. The full tables, and what these runs do not show, are in [docs/CHAOS_RESULTS.md](docs/CHAOS_RESULTS.md).

Bugs found and fixed along the way:

- **Silent persist failure.** Under load a SQLite write hit `SQLITE_BUSY`, and the coordinator logged a warning but still told the worker "success". One job in 500 stayed `RUNNING` forever. Fixed with a busy timeout and by returning the error.
- **`CompleteJob` erased job history.** It saved a nearly empty job record and reset `retry_count` and `run_after`. Fixed by having the FSM read the real job first.
- **Heartbeat reset ran before log replay finished.** A newly elected leader could reset heartbeats before older entries were applied, letting the watchdog wrongly reclaim in-flight jobs. A flaky test exposed it, and `raft.Barrier` fixed it.
- **A worker could give up on reporting a finished job too early.** The client allowed 12 tries per call, and redirects to a dead leader used them up. A call with a deadline now retries until the deadline.
- **A stale worker could complete a reassigned job.** Found with the chaos harness and fixed with fencing and idempotent effects; see the delivery guarantee below.

Details are in [FINDINGS.md](FINDINGS.md).

## What actually limits throughput

Median of three runs, in jobs/sec, on one laptop:

| | 1 node | 3 nodes | Limited by |
|---|---|---|---|
| Normal jobs, 2 / 4 / 8 workers | 0.89 / 1.76 / 3.48 | 0.87 / 1.73 / 3.18 | The simulated work |
| Whole job, no simulated work | about 77 | about 41 | The shared effect store |
| Coordinator alone | at least 3,442 | at least 497 | Not reached: still rising at 128 clients |

- **With normal jobs, the workers are the limit.** Jobs sleep 2 s on average and run about 1.11 times, so four workers can finish at most 1.80 jobs/sec. Everything else adds about 21 ms per run on 1 node and 40 ms on 3.
- **Without simulated work, the effect store is.** The evidence points to the busy disk: Raft's log and the workers' records are flushed to the same disk, which makes each write to the store slower.
- **Three nodes here share one disk.** On separate machines the difference between 1 and 3 nodes could look very different.

The tables, the tests behind this and what is still not known are in [FINDINGS.md](FINDINGS.md#phase-4-throughput).

## Design decisions and tradeoffs

The full reasoning is in [docs/HA_PLAN.md](docs/HA_PLAN.md).

- **3 nodes.** A majority of 2 survives one failure. Two nodes tolerate no failures, and four tolerate no more than three do (a majority of 3 is still just one failure).
- **Consistency over throughput.** Every state change is a Raft log entry that commits on a majority before it is applied. This costs a consensus round trip per write.
- **Deterministic `FSM.Apply`.** Nodes must reach identical state from the same log, so the leader generates IDs and timestamps and puts them in the command.
- **SQLite written inside `Apply`.** Each node's database always matches its FSM. If a write still fails after retries, the node exits. The alternative is silent divergence, and the other two nodes keep quorum while the failed node recovers from the Raft log on restart.
- **Heartbeats stay out of Raft.** Replicating them would put constant traffic in the log for state that is cheap to rebuild. The cost is that a new leader gives running jobs a fresh timeout window instead of knowing exactly how stale each was.
- **Idle polls skip the log.** A read-only check avoids proposing a `PollJob` entry when nothing is eligible.
- **Fencing and deduplication happen inside `Apply`.** A check on the leader before proposing could be out of date by the time the entry commits. Inside `Apply` the decision reads only replicated state, so every node agrees and the result survives failover. The full design is in [docs/FENCING_PLAN.md](docs/FENCING_PLAN.md).
- **Rescues have their own limit.** Separate from the failure retry limit, so worker crashes unrelated to a job don't use up its retries, and a job that crashes every worker still ends.

## Delivery guarantee

**At-least-once execution, at most one accepted outcome per attempt, and effectively-once effects for effects that go through the effect store.**

- A job is dispatched until it reaches `COMPLETED` or `PERMANENTLY_FAILED`. Runs can overlap (a paused worker may still be running when its job is dispatched again), so the work can run more than once. A job is dispatched at most 6 times: every dispatch ends in a completion, a failure or a rescue, and a job ends on its 4th failure or its 3rd rescue, so the most it can take is 3 failures, 2 rescues and 1 final dispatch.
- The coordinator accepts a completion or failure only from the job's current attempt. At most one completion is accepted per job, and it is credited to the worker holding the current attempt.
- An effect written through the effect store is applied at most once per job, and exactly once for every `COMPLETED` job: a worker reports completion only after the effect is in the store.
- With an idempotency key, a `SubmitJob` that is retried creates exactly one job. Reusing a key with a different payload is refused.

**Exactly-once delivery is not achievable.** A worker can finish the work and die before its report arrives. The coordinator cannot tell that apart from a worker that died before doing the work, so it must run the job again. Effectively-once comes from making the repeat harmless, not from preventing it.

**Limits:**

- It covers only effects that go through the store, keyed by job ID. Logs, metrics, the per-execution record and non-idempotent external calls happen once per run.
- `PERMANENTLY_FAILED` does not mean "no effect". A run can apply the effect and then die, or a stale run can apply it after the job has failed. The store, not the job status, says whether the effect happened.
- It assumes the machine keeps its power. On a Mac, a power cut could lose an effect already reported as done, because SQLite does not force the drive to write by default. Killing a process cannot. See [FINDINGS.md](FINDINGS.md#known-gaps).
- An applied effect does not imply `COMPLETED`. The store and the coordinator are not updated in one transaction.
- The effect must depend only on the job. The store keeps whichever run wrote first, and any of them must be acceptable.
- A submit without a key can still be duplicated, and two such jobs are two effects.
- Fencing does not stop a stale worker from doing work. It only stops that worker's report from counting.

## Other limitations

- **Simulated jobs only.** Workers sleep and fail at random, and the "effect" is a row in a local SQLite file standing in for a real side effect.
- **Local demo scale.** The cluster is 1 or 3 nodes on localhost and cannot change size, gRPC is plaintext with no authentication, and the queue never evicts finished jobs from memory.
- **No rolling upgrades.** New proto fields that an older binary would ignore carry the fencing data, so an upgrade stops the whole cluster first.
- **Requeued jobs go to the back of the queue, with no backoff after a rescue.**
- **The worker's `main` package has only one test, and the coordinator's only two.** The queue, FSM, store, cluster, client and effects packages are tested, and failover and fencing are verified by live runs of the chaos harness.
- **A worker gives up on reporting a finished job after 30 s.** If the cluster has no leader for about that long, the report can be lost. The job is then rescued and its work runs again; its effect is still applied once. See [FINDINGS.md](FINDINGS.md#phase-3-kills-restarts-and-quorum-loss).
- **Many busy workers can time out on the effect store.** With 16 workers and no simulated work, a few writes waited more than 5 s for its lock. Those jobs were retried and completed, but each such retry uses up one of a job's three. See [FINDINGS.md](FINDINGS.md#known-gaps).
- **`stop-system.sh` uses `kill -9`,** so it is a hard stop, not a graceful shutdown.

## What's next

- Docker Compose packaging.
