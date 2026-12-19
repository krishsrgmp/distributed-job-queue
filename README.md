# Distributed Job Queue

[![CI](https://github.com/krishsrgmp/distributed-job-queue/actions/workflows/ci.yml/badge.svg)](https://github.com/krishsrgmp/distributed-job-queue/actions/workflows/ci.yml)

A job queue written in Go. Clients submit jobs to a coordinator over gRPC, and workers poll for jobs, run them, and report back. Failed jobs retry with exponential backoff, and jobs whose worker goes silent are reclaimed by a heartbeat watchdog. The coordinator runs as a 3-node [hashicorp/raft](https://github.com/hashicorp/raft) cluster, so the queue keeps dispatching when one node dies. Each node mirrors the replicated state into its own SQLite database. In a 500-job test where the leader was killed mid-run, all 500 jobs finished and the three databases were byte-identical.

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

**Writes go through Raft.** `SubmitJob`, `PollJob`, `CompleteJob`, `FailJob` and the watchdog's requeue are encoded as commands and proposed to the Raft log. Once a command commits, every node's FSM applies it to its in-memory queue and then writes SQLite, synchronously, before `Apply` returns. The leader resolves everything non-deterministic (job IDs, timestamps) before proposing, so every node reaches the same state.

**Heartbeats are not replicated.** `SendHeartbeat` updates leader-local memory only. After an election, the new leader waits for the log to finish replaying (`raft.Barrier`), then gives every running job a fresh heartbeat window.

**Workers.** Each worker loops: poll, simulate 1-3 s of work, report success or failure (10% of runs fail by design), and send a heartbeat every 2 s while running. A job that has gone 10 s without a heartbeat is requeued by the leader's watchdog.

**Job lifecycle.** `PENDING`, `RUNNING`, then `COMPLETED`. A failed run goes back to `PENDING` with a delay of 2^n seconds (n is the retry count). After 3 retries the job becomes `PERMANENTLY_FAILED`.

| Path | Purpose |
|---|---|
| `coordinator/` | gRPC server, leader interceptor, watchdog |
| `worker/` | Polling worker with simulated jobs |
| `internal/queue/` | In-memory queue and state machine for jobs |
| `internal/fsm/` | Raft FSM wrapping the queue and the SQLite store |
| `internal/cluster/` | Raft node setup and `--peers` parsing |
| `internal/client/` | Leader-tracking gRPC client used by workers and the load test |
| `internal/store/` | SQLite persistence |
| `cmd/loadtest/` | Submits jobs and watches all three databases |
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

Run the load test from the repository root:

```bash
go run ./cmd/loadtest --jobs 500 --timeout 10m
```

The default `--timeout` is 60 s, which is too short for 500 jobs at about 1.8 jobs/sec (a run takes roughly 280 s). The tool submits the jobs, watches all three nodes' `jobs.db` files, and prints throughput and latency percentiles when every job reaches a terminal state.

To test failover, kill the leader's PID (find it in `logs/coordinator-*.log`, where the leader logs "became leader", and in `.pids`) while the load test runs. Kill by exact PID, not by pattern.

Stop everything:

```bash
./stop-system.sh
```

It kills only the PIDs recorded in `.pids`, and only if each is still running one of this project's binaries. Use `go test -race ./...` to run the unit tests.

### Chaos testing

With no cluster running (the harness starts its own, and wipes `data/` and `logs/` first):

```bash
go run ./cmd/chaos --scenario worker-pause
```

```bash
go run ./cmd/chaos --scenario leader-pause
```

Worker-pause shows the known fencing gap: a worker paused past the heartbeat timeout resumes, finishes, and is credited for a job another worker is also running, so the work runs twice. Leader-pause is a control and passes. Results are in [FINDINGS.md](FINDINGS.md).

## Results and bugs found

| Run | Setup | Completed | Throughput |
|---|---|---|---|
| Baseline, before fix | 1 coordinator, 4 workers, 500 jobs | 499/500 | 0.8 jobs/sec |
| Baseline, after fix | 1 coordinator, 4 workers, 500 jobs | 500/500 | 1.8 jobs/sec |
| HA failover | 3-node Raft, 4 workers, 500 jobs, leader killed mid-run | 500/500 | 1.7 jobs/sec |

The before-fix figure is low because the load test waited on the stuck job until its timeout, not because the fix made the system faster.

After the failover run, the three nodes' databases were byte-identical.

Bugs found and fixed along the way:

- **Silent persist failure.** Under load a SQLite write hit `SQLITE_BUSY`, and the coordinator logged a warning but still told the worker "success". One job in 500 stayed `RUNNING` forever. Fixed with a busy timeout and by returning the error.
- **`CompleteJob` erased job history.** It saved a nearly empty job record and reset `retry_count` and `run_after`. Fixed by having the FSM read the real job first.
- **Heartbeat reset ran before log replay finished.** A newly elected leader could reset heartbeats before older entries were applied, letting the watchdog wrongly reclaim in-flight jobs. A flaky test exposed it, and `raft.Barrier` fixed it.

Details are in [FINDINGS.md](FINDINGS.md).

## What actually limits throughput

At this load, throughput is bounded by the workers' simulated job time, not by the coordinator. Jobs sleep 1-3 s (mean 2 s), and 10% of runs fail and retry up to 3 times, about 1.11 runs per job. Four workers can therefore finish at most 4 / 2 s / 1.11, or about 1.80 jobs/sec, which matches the measured 1.8. Raft and SQLite add milliseconds per job and don't show at this load. The HA run's 1.7 fits the pause during failover.

The coordinator's own throughput ceiling has not been measured yet. That needs a run with more workers or shorter jobs.

## Design decisions and tradeoffs

The full reasoning is in [docs/HA_PLAN.md](docs/HA_PLAN.md).

- **3 nodes.** A majority of 2 survives one failure. Two nodes tolerate no failures, and four tolerate no more than three do (a majority of 3 is still just one failure).
- **Consistency over throughput.** Every state change is a Raft log entry that commits on a majority before it is applied. This costs a consensus round trip per write.
- **Deterministic `FSM.Apply`.** Nodes must reach identical state from the same log, so the leader generates IDs and timestamps and puts them in the command.
- **SQLite written inside `Apply`.** Each node's database always matches its FSM. If a write still fails after retries, the node exits. The alternative is silent divergence, and the other two nodes keep quorum while the failed node recovers from the Raft log on restart.
- **Heartbeats stay out of Raft.** Replicating them would put constant traffic in the log for state that is cheap to rebuild. The cost is that a new leader gives running jobs a fresh timeout window instead of knowing exactly how stale each was.
- **Idle polls skip the log.** A read-only check avoids proposing a `PollJob` entry when nothing is eligible.

## Known limitations

- **No worker fencing.** `CompleteJob`, `FailJob` and `SendHeartbeat` carry only a job ID. After a failover or a watchdog requeue, a stale worker can complete a job that was reassigned, so delivery is at-least-once: a job can run more than once.
- **Heartbeat rescue never increments `retry_count`.** A job that crashes every worker that runs it can loop forever.
- **No `SubmitJob` idempotency.** A client that retries after a lost response can create a duplicate job.
- **Simulated jobs only.** Workers sleep and fail at random. There is no real side effect to protect.
- **Local demo scale.** The topology is a fixed 3 nodes on localhost, gRPC is plaintext with no authentication, and the queue never evicts finished jobs from memory.
- **Coordinator and worker `main` packages have no tests.** The queue, FSM, store, cluster and client packages do, and failover has been verified by live runs rather than automated tests.
- **`stop-system.sh` uses `kill -9`,** so it is a hard stop, not a graceful shutdown.

## What's next

- Fencing tokens so a stale worker's result is rejected, plus idempotent side effects.
- A client-supplied idempotency key on `SubmitJob`.
- A cap on heartbeat rescues so poison-pill jobs end `PERMANENTLY_FAILED`.
- A chaos harness (paused leaders, paused workers, quorum loss) with automated invariant checks.
- A worker sweep, plus runs with near-zero job time, to find the coordinator's own throughput ceiling, and Docker Compose packaging.
