# Chaos results (Phase 3)

What happened when `cmd/chaos` killed, restarted and paused the processes of a 3-node cluster. The
scenarios, and why each check exists, are in [CHAOS_PLAN.md](CHAOS_PLAN.md).

All 19 recorded runs passed every check. That is a statement about these runs, not a guarantee: see
[Limits](#limits). No recorded run failed, was repeated, or was left out.

## How the runs were made

- **Date:** 2026-12-21.
- **Commit:** `6665ac7` for all runs except `failover-time`. That one was made earlier the same day, just
  before its code was committed as `9fdeb84`. The code it measures with, the coordinator and the worker
  did not change between the two commits.
- **Machine:** one MacBook Pro (Apple M2 Pro, 10 cores, 16 GB), macOS 14.8.9, Go 1.27.4. All
  processes ran on it and talked over localhost.
- **Runs:** one at a time, three per scenario, each on a freshly wiped cluster of 3 coordinators. The
  worker failure rate was 0, so every rescue comes from a fault, not from a job that failed.

| Scenario | Flags | Jobs | Workers | Simulated work |
|---|---|---|---|---|
| worker-kill | `--scenario worker-kill` | 500 | 4 | 1-3 s |
| worker-kill (5 s) | `--scenario worker-kill --kill-every 5s` | 500 | 4 | 1-3 s |
| leader-kills | `--scenario leader-kills` | 200 | 4 | 1-3 s |
| follower-kill | `--scenario follower-kill` | 600 | 4 | 1-3 s |
| quorum-loss | `--scenario quorum-loss` | 100 | 4 | 1-3 s |
| leader-pause (held) | `--scenario leader-pause --leader-hold 15s --work-min 25s --work-max 30s --jobs 9` | 9 | 3 | 25-30 s |
| failover-time | `--scenario failover-time` (20 trials) | 20 | 4 | 1-3 s |

Some scenarios submit a few extra jobs of their own, such as the markers that prove a node caught up.

One rehearsal of the held leader-pause came before the recorded runs, with the same flags. It passed. It
is not counted above, and is mentioned below only where it is named.

## Every recorded run

The five checks:

1. Every job ends `COMPLETED` or `PERMANENTLY_FAILED`, within a deadline.
2. At most one completion is accepted per job, and only from its final attempt.
3. Every completed job has exactly one applied effect.
4. All three nodes are live at the end, and their databases hold identical rows.
5. Every rescue (a job taken back because its heartbeats stopped) matches exactly one fault the
   harness caused.

"Other checks" are the scenario's own rules, plus one that every run has: no process died unless the
harness killed it. Seeds were taken from the clock. A dash means the scenario has none.

| Run | Seed | Checks 1-5 | Other checks | Kills | Rescues, by cause | Dispatched more than once | Work finished more than once | Capped |
|---|---|---|---|---|---|---|---|---|
| worker-kill 1 | 1797905872099 | Pass | 1 of 1 | 25 | 24 killed holding it | 23 | 0 | 0 |
| worker-kill 2 | 1797906142236 | Pass | 1 of 1 | 25 | 24 killed holding it | 23 | 0 | 0 |
| worker-kill 3 | 1797906422519 | Pass | 1 of 1 | 22 | 21 killed holding it | 20 | 0 | 0 |
| worker-kill (5 s) 1 | 1797906743214 | Pass | 1 of 1 | 58 | 56 killed holding it | 50 | 1 | 1 |
| worker-kill (5 s) 2 | 1797907033783 | Pass | 1 of 1 | 52 | 50 killed holding it | 45 | 0 | 0 |
| worker-kill (5 s) 3 | 1797907306982 | Pass | 1 of 1 | 55 | 51 killed holding it, 1 killed mid-poll | 46 | 1 | 0 |
| leader-kills 1 | - | Pass | 2 of 2 | 5 | 1 lost report | 1 | 1 | 0 |
| leader-kills 2 | - | Pass | 2 of 2 | 5 | 0 | 0 | 0 | 0 |
| leader-kills 3 | - | Pass | 2 of 2 | 5 | 1 lost report | 1 | 1 | 0 |
| follower-kill 1 | - | Pass | 5 of 5 | 1 | 0 | 0 | 0 | 0 |
| follower-kill 2 | - | Pass | 5 of 5 | 1 | 0 | 0 | 0 | 0 |
| follower-kill 3 | - | Pass | 5 of 5 | 1 | 0 | 0 | 0 | 0 |
| quorum-loss 1 | - | Pass | 7 of 7 | 2 | 4 lost reports | 4 | 4 | 0 |
| quorum-loss 2 | - | Pass | 7 of 7 | 2 | 4 lost reports | 4 | 4 | 0 |
| quorum-loss 3 | - | Pass | 7 of 7 | 2 | 4 lost reports | 4 | 4 | 0 |
| leader-pause (held) 1 | - | Pass | 2 of 2 | 0 | 0 | 0 | 0 | 0 |
| leader-pause (held) 2 | - | Pass | 2 of 2 | 0 | 0 | 0 | 0 | 0 |
| leader-pause (held) 3 | - | Pass | 2 of 2 | 0 | 0 | 0 | 0 | 0 |
| failover-time | 1797903065434 | Pass | 2 of 2 | 20 | 0 | 0 | 0 | 0 |

"Dispatched more than once" and "work finished more than once" differ because a worker killed partway
through a job never finishes it. Every completed job had one applied effect, however often its work
finished.

## worker-kill

A random worker was killed about every 10 s, or every 5 s, and replaced.

- **One job was lost to the rescue cap.** In 5 s run 1, job `f37bfe45` was held by three workers that
  were killed, at +24.3 s, +252.9 s and +276.6 s. The third rescue ends a job, so it became
  `PERMANENTLY_FAILED`, and its work never finished. Nothing was wrong with the job. The run passes
  because kills explain all three rescues. One such run in three is not a rate.
- **Two jobs' work finished twice, and applied once.** They are `f273834a` in 5 s run 1 and `10fb88dc`
  in 5 s run 3. In both, the first worker was killed after it had recorded that the work ran, but
  before it applied the effect. The job was rescued, and attempt 2 ran the work again and applied the
  effect. The harness's own output labels attempt 1 "already applied", which is wrong: nothing had been
  applied yet.
- **One worker was killed mid-poll,** in 5 s run 3: the leader had dispatched job `15d635a0` to it, but it
  never logged receiving it. The job was rescued.
- **Not every kill causes a rescue.** Some workers held nothing. Two held a job whose completion had just
  been accepted (see [below](#completed-with-no-logged-acknowledgment)).

## leader-kills

Five times per run, the leader was killed, another took over, the old one was restarted, and all three
nodes were proved caught up before the next kill. Times count from the start of the harness.

| Run | Kills at (s) | New leader seen after (s) | All caught up after the restart (s) | Last job done at (s) |
|---|---|---|---|---|
| 1 | 6.2, 8.1, 11.1, 13.0, 15.1 | 1.5, 2.9, 1.7, 1.7, 2.5 | 0.4, 0.1, 0.1, 0.4, 0.1 | 116.0 |
| 2 | 5.6, 7.5, 9.6, 11.1, 13.0 | 1.5, 1.9, 1.4, 1.7, 2.7 | 0.4, 0.1, 0.1, 0.1, 0.4 | 120.1 |
| 3 | 6.1, 8.8, 11.2, 12.8, 15.6 | 2.3, 2.2, 1.2, 2.6, 1.6 | 0.4, 0.1, 0.4, 0.1, 0.1 | 115.6 |

- **The kills land back to back, early.** Nodes catch up in under half a second here, so all five kills
  came in the first 16 s, and the last new leader was in place by 17.6 s. The rest of each run, up to
  about 2 minutes, had no faults. These runs test rapid repeated failovers, not failovers spread over
  a long run.
- "New leader seen after" is when the harness saw the log line. It is not the failover time, which is
  measured [below](#failover-time).
- **In all three runs, one worker ran out of tries to report a finished job.** The client allows 12 tries
  per call, and redirects to a leader that has just died use them up too.

| Run | Worker | Job | Reporting from | Gave up at | What happened to the job |
|---|---|---|---|---|---|
| 1 | worker-1 | `93ef0ae3` | 21:48:58 | 21:49:10 | Rescued, work done again, effect applied once |
| 2 | worker-2 | `e3c094f2` | 21:50:55 | 21:51:05 | `COMPLETED`: an earlier try had committed. No rescue |
| 3 | worker-2 | `b3f37ad2` | 21:52:57 | 21:53:08 | Rescued, work done again, effect applied once |

The cause and the evidence are in [FINDINGS.md](../FINDINGS.md#phase-3-kills-restarts-and-quorum-loss).

## follower-kill

A follower was killed once it had taken a snapshot, left down, and restarted.

| Run | Killed | Snapshot index | Killed after submission | Down for | Jobs completed meanwhile | Jobs restored from the snapshot | Caught up after restart |
|---|---|---|---|---|---|---|---|
| 1 | node3 | 1029 | 102 s | 20.0 s | 39 | 600 | 1.0 s |
| 2 | node3 | 1117 | 119 s | 20.0 s | 38 | 600 | 1.1 s |
| 3 | node2 | 1097 | 120 s | 20.0 s | 39 | 600 | 1.0 s |

Each time the follower restored its jobs from the snapshot, leadership did not change, and no job was
rescued. In all three runs the leader was node1.

## quorum-loss

Both followers were killed, leaving the leader, node1, alone for 30 s. Then they were restarted one at a
time.

| Run | Outage | Outage submits refused | Stray sent after the second kill | Stray's answer | Stray's entry | First write after the restart | All caught up after the last restart |
|---|---|---|---|---|---|---|---|
| 1 | 30.0 s | 15 of 15 | 2 ms | error after 509 ms | landed | 1.0 s | 0.3 s |
| 2 | 30.1 s | 15 of 15 | 1 ms | error after 510 ms | landed | 0.8 s | 0.3 s |
| 3 | 30.1 s | 15 of 15 | 2 ms | error after 510 ms | landed | 1.1 s | 0.3 s |

- **The 15 submits sent during each outage were refused,** and none of them had created a job. When each
  was sent again after recovery, it created one.
- **The stray submit is different: it returned an error, but it landed.** It was sent within 2 ms of the
  second kill, before the leader knew it was alone. The leader wrote the entry to its own log, could
  not commit it, stepped down, and answered "not leader". When a follower came back, node1 won the
  election with that entry still in its log, and the entry committed. Sending the same key again
  returned the job that already existed. **So an error from a submit does not mean the job was not
  created.** The idempotency key is what makes a retry safe.
- **No write was acknowledged while node1 was alone,** and its 100 rows did not change after it stepped
  down.
- **All 4 jobs in flight were rescued in each run.** Their workers finished, tried to report for about
  17 s, and gave up. Each job's work ran twice and its effect was applied once.
- Sending the 15 outage keys, the stray's key and the recovery probe's key left exactly one job per key.

## leader-pause (held)

The leader was stopped until another node won, then for 15 s more, and resumed. By then it was no longer
the leader but did not know it, and every job it knew of looked abandoned. The three jobs in flight were
still running under the new leader, so a requeue that wrongly committed would have failed check 5.

| Run | New leader after | Stopped for | Why it stepped down | Requeue | Own entry discarded |
|---|---|---|---|---|---|
| 1 | 1.9 s | 16.9 s | lease expired | not tried | none |
| 2 | 1.8 s | 16.8 s | lease expired | tried, refused | none |
| 3 | 1.8 s | 16.8 s | lease expired | tried, refused | none |
| *Rehearsal* | 2.8 s | 17.8 s | newer term | tried, refused | index 18 |

- In runs 2 and 3 the old leader's watchdog tried to requeue the jobs, and the request was refused. In
  run 1 it stepped down first and tried nothing. Which comes first is a race.
- No requeue took effect, and no job was rescued.
- **An entry the old leader had written being discarded was seen only in the rehearsal,** in none of the
  recorded runs. There it wrote an entry at index 18 of its own log, and the new leader's log replaced
  it. The log does not say what the entry held. The requeue is the only thing that node proposed after
  waking, and every earlier dispatch had already committed, so it was almost certainly the requeue.

## failover-time

The time from just before the leader is killed to the first write the cluster acknowledges, over 20
trials in one run, seed 1797903065434.

**Min 1.312 s, median 2.016 s, max 2.781 s.** No trial was dropped or repeated.

| Trial | Killed at | Old leader | New leader | Time | Last refused probe sent | Campaigns | Jobs in flight | Caught up after restart |
|---|---|---|---|---|---|---|---|---|
| 1 | 20:31:21.644 | node1 | node2 | 1.467 s | 1.422 s | 2 | 0 | 0.4 s |
| 2 | 20:31:26.833 | node2 | node1 | 1.840 s | 1.798 s | 2 | 0 | 0.1 s |
| 3 | 20:31:33.139 | node1 | node3 | 2.091 s | 2.047 s | 2 | 0 | 0.4 s |
| 4 | 20:31:36.754 | node3 | node1 | 1.792 s | 1.746 s | 2 | 1 | 0.1 s |
| 5 | 20:31:40.103 | node1 | node2 | 1.791 s | 1.748 s | 2 | 0 | 0.4 s |
| 6 | 20:31:43.815 | node2 | node3 | 1.468 s | 1.421 s | 2 | 1 | 0.1 s |
| 7 | 20:31:48.746 | node3 | node1 | 2.595 s | 2.547 s | 2 | 0 | 0.1 s |
| 8 | 20:31:52.907 | node1 | node3 | 2.242 s | 2.195 s | 2 | 1 | 0.4 s |
| 9 | 20:31:57.271 | node3 | node1 | 2.721 s | 2.673 s | 2 | 1 | 0.1 s |
| 10 | 20:32:04.858 | node1 | node2 | 1.312 s | 1.272 s | 2 | 0 | 0.4 s |
| 11 | 20:32:10.082 | node2 | node3 | 1.769 s | 1.722 s | 2 | 0 | 0.1 s |
| 12 | 20:32:15.108 | node3 | node2 | 2.781 s | 2.747 s | 2 | 0 | 0.1 s |
| 13 | 20:32:22.751 | node2 | node1 | 2.513 s | 2.472 s | 2 | 0 | 0.1 s |
| 14 | 20:32:26.525 | node1 | node3 | 2.018 s | 1.973 s | 2 | 1 | 0.4 s |
| 15 | 20:32:31.066 | node3 | node2 | 2.639 s | 2.598 s | 2 | 1 | 0.1 s |
| 16 | 20:32:37.573 | node2 | node1 | 2.014 s | 1.972 s | 2 | 0 | 0.1 s |
| 17 | 20:32:41.150 | node1 | node3 | 1.861 s | 1.823 s | 2 | 1 | 0.4 s |
| 18 | 20:32:46.231 | node3 | node2 | 2.468 s | 2.421 s | 2 | 0 | 0.1 s |
| 19 | 20:32:52.469 | node2 | node1 | 2.316 s | 2.272 s | 3 | 0 | 0.1 s |
| 20 | 20:32:59.848 | node1 | node2 | 1.663 s | 1.620 s | 2 | 0 | 0.4 s |

- "Last refused probe sent" is when the harness last asked the new leader and was refused, so the write
  became possible after it. It was 34-48 ms before the acknowledgment in every trial.
- "Campaigns" counts how often a survivor stood for election before the write.
- The time includes up to 25 ms of waiting for the next probe.
- It measures a killed leader on one machine, with little load and default Raft timeouts. It is not the
  time to notice a network partition, nor the time for a worker to find the new leader. The maximum is
  the slowest of 20, not a limit.
- A 3-trial run was made first, to try the scenario out. It gave 1.791, 2.544 and 2.320 s, and is not
  part of the 20.

## Completed, with no logged acknowledgment

Three jobs are `COMPLETED` on every node although no worker logged that the coordinator had accepted the
report. Check 2 notes this and does not fail it: the completion committed, and only the answer was lost.

| Run | Job | Why no answer was logged |
|---|---|---|
| worker-kill 3 | `02d5e123` | The worker was killed at about the moment the coordinator accepted attempt 2, before it logged an answer |
| worker-kill (5 s) 3 | `0370d6f2` | The worker was killed at about the moment the coordinator accepted attempt 1, before it logged an answer |
| leader-kills 2 | `e3c094f2` | The leader was killed before it could answer. The connection dropped on the worker's 4th try, and the next leader counted 3 running jobs where that one had counted 4. None of the worker's other tries reached a live leader |

Each has one execution of the attempt that completed, and one applied effect.

## Limits

- **One machine.** Every process shares one clock, one disk and the loopback network. Nothing here tests
  a network partition, a slow link, a disk fault or a clock change. A killed node always came back with
  its disk intact.
- **No snapshot sent by a leader.** Every restarted node caught up from its own disk and the leader's
  log. No node ever needed a snapshot sent by the leader, so that path was not exercised in these runs.
- **Simulated work.** A job is a sleep, and its effect is a row in a local SQLite file.
- **No job failed on its own.** The failure rate was 0, so retries were not mixed with rescues.
- **Small counts.** There were three runs of each scenario, and 20 failover trials in one run. They can
  show that something happens. They cannot show that it never does, or how often it does.
- **Always the same starting leader.** node1 led first in every recorded run, so it was always the
  survivor in quorum-loss.
- **Light load.** There were at most 4 workers at a time.

**Never seen live,** so covered only by unit tests:

- **A lost poll reply:** a job dispatched just as the leader dies, so no worker receives it. Check 5 has a
  cause for it, but no recorded run produced one, and no earlier run that had check 5 did either.
  *Update, 2026-12-23:* a later `leader-kills` run produced one, and check 5 accounted for it. See
  [FINDINGS.md](../FINDINGS.md#phase-3-kills-restarts-and-quorum-loss).
- **A report that arrives after its job was taken back during an outage.** Check 5 counts "lost" and
  "late" reports as one cause. All 14 in these runs were lost: the worker gave up.
- **A job capped by outages alone,** which check 5 would fail.

The other cause check 5 knows, a worker paused while holding a job, belongs to the `worker-pause` and
`poison` scenarios, which are not part of these recorded runs. It was seen in one run of each earlier in
Phase 3.
