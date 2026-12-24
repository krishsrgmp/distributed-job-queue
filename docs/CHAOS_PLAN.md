# Phase 3: Chaos suite (kills, restarts, quorum loss, failover time)

## Context

Phase 2 closed the fencing, idempotency and poison-pill gaps, and `cmd/chaos` shows it with
paused processes. The harness has never killed or restarted anything, so three claims are
untested: a dead worker's job is recovered, a killed node rejoins with the right state, and the
cluster refuses writes without a quorum and recovers afterwards. Failover time has never been
measured.

Outcome: six more scenarios, each runnable on its own, a fifth check that explains every
heartbeat rescue, and a results table in `docs/CHAOS_RESULTS.md`.

Rules for the whole phase:

- Signal and kill only exact PIDs from `.pids`, through the existing `signaler`.
- `MaxRescues` stays 3 and stays enabled.
- A failing check stops the work until its cause is known. The check is not loosened to pass.
- No change to queue, Raft or worker behaviour. The only edits outside `cmd/chaos` are one reason
  string and some log lines (Stage 0a).

---

## 1. Facts from the code that shape the design

| Fact | Consequence |
|---|---|
| `start-system.sh` exits after launching, so its processes are not the harness's children. | The harness can `Wait` only on processes it starts. For the originals, "dead" means `kill(pid, 0)` returns `ESRCH`. |
| The worker's `--effects-dir` default is relative (`data/effects`). | A replacement must run with the repo root as its working directory, or its effects go to another store. |
| `isOurs` looks for the binary's absolute path in the command line. | Launch by absolute path. A dead worker's PID could be reused by another of our workers, so death is recorded on the `proc`, not re-derived from `ps`. |
| Raft doesn't save its commit index. A restarted node replays from its last snapshot, and `Save` is `INSERT OR IGNORE`. | Old rows look right before replay starts. Only a row that did not exist before the restart proves catch-up. |
| A node snapshots only after 1024 log entries, checked every 30-60 s. A job writes about 3 entries (submit, poll, complete). | A 100-200 job run restarts nodes that have no snapshot. `follower-kill` needs 600 jobs to cover restoring from one. |
| Every new leader resets the heartbeat of every RUNNING job. | An orphaned job's 10 s deadline restarts at each election, so rescue times are measured from the latest one. |
| The worker logs "completed successfully" before it reports to the coordinator. | That line is not an outcome. Only the coordinator's answer is. |
| The leader's log replication to a dead peer backs off to 10.24 s, uncapped by the heartbeat. | Catch-up after a 20 s outage can take 10 s or more. That is normal; the limit is 30 s. |
| gRPC reconnects back off 1 s, 1.6 s, 2.6 s and so on. | After 30 s down, a worker may not retry a restarted node for over 10 s. The harness's direct submits cap this backoff at 50 ms, and `proveCaughtUp` uses a new client each time, so neither inherits it. |
| A Raft follower checks for its leader on a random 1-2 s timer, and refuses to back a candidate until its own check has failed. | A new leader needs both survivors to have noticed, which takes up to about 3 s. This decides the failover time. |
| Workers stop heartbeating before they call `CompleteJob`, which gives up after 12 tries (17 s of backoff). *Since 2026-12-23 it keeps trying for its full 30 s.* | A finished job can be rescued while its worker is alive and still reporting. |
| A killed worker leaves an execution record only if its work had finished. | "Dispatched more than once" and "work finished more than once" are different counts. Report both. |
| Coordinator and worker log lines have 1 s resolution. | Order events by log line position where possible. Time matches allow 2 s. |

## 2. Stage 0: groundwork

### 0a. Reason string and log lines

- `internal/queue/queue.go`: the reason becomes `abandoned: rescued %d times with no heartbeat
  (last attempt %d)`. Update `internal/queue/poison_test.go`, `internal/fsm/poison_test.go`,
  `internal/store/columns_test.go` and `docs/FENCING_PLAN.md` §4. FINDINGS.md keeps the old text,
  since it quotes recorded runs. The reason is replicated state, so this is a full-cluster upgrade.
- `internal/client/leader.go`: one line for each silent retry path (redirect with no leader known;
  transient error), naming the operation, the address tried, the address next and the backoff.
  Tested in `leader_test.go` by capturing the log. The transient line is printed before its
  backoff, the no-leader line after it (up to 2 s later): that path picks the next address only
  once the wait is over, and logging earlier would mean guessing it or changing the retry order.
- `coordinator/main.go`: add `attempt=N` to the "dispatched job" line. Check 5 needs it to match a
  dispatch that no worker logged. Tested in `coordinator/main_test.go` on a one-node cluster.

### 0b. Process control (`cmd/chaos/spawn.go`, `procs.go`, `leader_pause.go`)

- **`kill(p)`**: sends SIGKILL through `signaler.send`, waits until the process is gone, marks the
  `proc` dead with the time, and returns the instant just before the `kill` syscall. (`send` runs
  `ps` first, which would otherwise add to the failover time.) A dead `proc` is never signalled
  again.
- **`startWorker()` and `restartCoordinator(node)`**:
  - Same arguments as `start-system.sh`, `Dir` = repo root, `Setpgid`, output straight to a file.
  - Append `<role> <pid>` to `.pids` right after start. If that fails, kill the child and stop.
  - One goroutine per child calls `Wait`, so no zombie is left.
  - The k-th worker line in `.pids` still maps to `logs/worker-k.log`, so a fifth worker is
    `worker-5`.
  - A restarted coordinator opens its log with `O_APPEND`, and its new `proc` records the line
    count at that moment.
- **Argument drift guard:** at startup, compare the arguments the harness would use with the
  running originals' command lines from `ps -ww`, which never cuts long lines. Refuse to run if
  they differ.
- **History:** dead workers stay in `cl.workers`, so their logs still count. A restarted
  coordinator replaces its old `proc`, because both share one log.
- **`currentLeader()`**: looks only at live, unstopped coordinators, and only at lines written
  since that process started. No leader is a distinct result from two.
- **`proveCaughtUp(nodes…)`**: submits a job with a new key, adds its id to `h.submitted`, and
  waits up to 30 s for the row in each named node's database. Entries apply in log order, so that
  row proves every earlier entry was applied too. The marker is a real job and must also finish.
- **Unexpected exits:** a process that died without the harness killing it fails the run, as an
  unnumbered line after the checks. Check 4 requires all three coordinators live at the end; before
  this stage, two live nodes passed.
- **Cleanup:** the harness reads `.pids` before `stop-system.sh` deletes it, then confirms every PID
  in it is gone.

**Tests** (`cmd/chaos/spawn_test.go`): the helpers run against real child processes (the test binary
re-executed): no zombie, `.pids` appended, log appended, a dead worker's reused PID never signalled,
an orphan the harness did not start, a child that cannot be recorded, an unexpected exit.
`currentLeader` with a killed leader and an appended log; argument drift; the marker row; check 4
with two live nodes.
**Live:** `none` and `leader-pause`, plus a one-off smoke run. Neither scenario calls the new
helpers, so without it they would first meet the real binaries in Stage 1. It killed two workers, two
leaders and a restarted follower, and replaced or restarted each. It is not kept in the repository:
Stages 1-3 cover the same ground.

### 0c. Check 5, defaults and the job table

- **Defaults** come from one table per scenario (`scenarioSizes`). A flag given explicitly always
  wins. The table already holds the scenarios below, but each is refused until its stage adds it.

| Scenario | Jobs | Workers | Work | Deadline |
|---|---|---|---|---|
| worker-kill | 500 | 4 | 1-3 s | 12 m |
| leader-kills | 200 | 4 | 1-3 s | 6 m |
| follower-kill | 600 | 4 | 1-3 s | 12 m |
| quorum-loss | 100 | 4 | 1-3 s | 6 m |
| failover-time | 20 | 4 | 1-3 s | 15 m |
| existing scenarios | unchanged | | | |

- **Job table:** above 50 jobs, print only unusual rows (not COMPLETED, attempt above 1, any retry
  or rescue, or a count of acks, effects or executions other than 1), then how many were omitted.

**Check 5: every rescue is accounted for** (`cmd/chaos/rescues.go`)

1. **Arithmetic.** COMPLETED: `attempt = retries + rescues + 1`. PERMANENTLY_FAILED:
   `attempt = retries + rescues`.
2. **Which attempts were rescued.** Every attempt that neither completed nor was reported failed.
   This comes from the final row and worker logs, not from "requeued" lines, because a leader can
   die between committing a requeue and logging it.
3. **Cause.** Each rescued (job, attempt) must match exactly one:

| Cause | Evidence required |
|---|---|
| Worker killed holding it | The last job the killed worker's log shows received is that attempt, with no line ending its hold: "coordinator acknowledged", "already resolved", `CompleteJob error` or "abandoning" |
| Worker killed mid-poll | No worker logged receiving it, and the leader dispatched it within 2 s of killing a worker that held nothing |
| Worker paused holding it | The harness put that worker under SIGSTOP while its log showed it holding that attempt (`worker-pause`, `poison`) |
| Poll reply lost in an outage | No worker logged receiving it, and it was dispatched during or just before an outage. If the leader died before logging the dispatch, the requeue must come 10-20 s after the latest "became leader" line before it, and that election must follow an outage |
| Report lost or late in an outage | A worker held it, logged `CompleteJob error`, `FailJob error` or `already resolved` for that attempt, and was reporting during an outage |

An outage runs from killing or stopping the leader, or losing quorum, until the next "became
leader". One worker kill explains at most one rescue. Anything unmatched **fails**, with every log
line for that job. So does a rescue that fits two causes, since one of them must be wrong.

A scenario calls `startOutage` just before the signal that causes one. It records how long each
coordinator log is, and the outage ends at the first "became leader" line past that point. Times
alone could not tell that line from an earlier election's when an election and the next kill fall in
the same second. SIGSTOPs are recorded by the signaler, and kills on the `proc`.

A worker that logged `CompleteJob error` had already given up on the job, so a kill just after that
did not cause the rescue. Counting it as "killed holding it" would also make it fit two causes.

"Latest" matters in `leader-kills`. A job orphaned by one leader kill can still be waiting when the
next leader is elected, and its deadline then starts again. The node that logs the requeue is the
leader, so its own log holds both lines. If a leader dies between committing a requeue and logging
it, there is no line to time. That rescue is unmatched too: it fails and is read by hand.

Two causes go beyond "killed worker" and "lost in an outage". Without *paused*, the existing
`worker-pause` and `poison` scenarios would fail the check. Without *mid-poll*, a worker killed
between the dispatch committing and its "received" line would look unexplained.

4. **Capped jobs.** A job that hit the rescue cap fails the run in every scenario, unless worker
   kills or pauses explain all its rescues. Then it passes, reported as **"capped by the
   harness"**. A job capped by outages alone is a healthy job lost, so it fails.

**Tests:** each cause; a lost poll with two elections before the requeue, timed from the second; a
killed worker whose log ends at "completed successfully" (still held the attempt); one whose log
ends at "already resolved" (did not); an unexplained rescue; one kill claimed by two rescues; bad
arithmetic; a capped job explained and unexplained; table filtering; defaults against explicit flags.
Check 5 was also replayed on the logs of 0b's smoke run, which has a worker killed holding a job and
one killed mid-poll: it named both, and failed when one kill was withheld. The live runs below only
produce the *paused* cause. Killed workers are first checked live in Stage 1, and outages in
Stage 2.
**Live:** `none`, `worker-pause`, `leader-pause` and `poison`, once each, pass all five checks.

---

## 3. Scenarios

Each prints its timeline and adds its own pass/fail lines after checks 1-5.

### Stage 1: `worker-kill`

- Four worker slots. Wait a random 0.5-1.5 × `--kill-every` (default 10 s), kill the worker in a
  random slot, start a replacement there, and repeat until every job is terminal.
- `--seed` is logged, and chosen from the clock if not given. It fixes the kill times and slots,
  not the whole run: work durations, ids and elections still vary. Kill times count from the start
  of the scenario, not from the last replacement, so a slow start does not shift the later ones.
  A kill lands a little after its time, since the harness polls in between: at most 0.18 s in the
  Stage 1 run of 500 jobs.
- The kills also stop at the run's deadline. Check 1 then fails the run.
- **Report:** kills (busy or idle worker), rescues by cause, jobs dispatched more than once, jobs
  whose work finished more than once, capped jobs. Each kill also gets a line saying what the worker
  held and what became of it. "Holding nothing" covers an idle worker and one killed mid-poll.
- **Pass:** checks 1-5. A run that ends before its first kill is an error, not a pass: the checks
  would hold on a run that tested nothing.

**Tests** (`cmd/chaos/worker_kill_test.go`): the schedule (same seed, same kills; spacing; every slot
hit); the flags, including an explicit seed of 0; the loop against real child processes, with each
kill taking the worker then in the scheduled slot; no kills; the deadline; the report's counts.

**Prediction, not a result.** A rough simulation lost a healthy job to the cap in about 48%, 8.5%
and 1% of runs, with a kill every 5, 10 and 20 s on average. Three runs at 10 s cannot confirm or
refute 8.5%: if it is exactly right, all three show no capped job about 77% of the time. The
results give measured counts only.

### Stage 2: `leader-kills`

- Once jobs are running, repeat five times: kill the leader, wait for exactly one new leader,
  restart the old node, `proveCaughtUp` on all three nodes, then start the next kill.
- **Report:** each round's old and new leader, time to the new leader's log line, catch-up time,
  whether jobs were in flight, and any rescue with no worker dead (reported, not failed).
- **Timing catch-up:** measure it from the restart. `proveCaughtUp` logs the time from its marker's
  submit, which leaves out the node's startup and any wait before the submit.
- **Pass:** checks 1-5, five kills, and catch-up proved before each next kill. The last two are an
  unnumbered line after the checks.
- If no single leader appears within 60 s, or a node does not catch up, the kills stop and the run
  fails. The checks still run, so the failure comes with their evidence.
- The time to a new leader is when the harness sees the line, within a 0.1 s poll or a little more.
  It is not the failover time, which Stage 5 measures from an acknowledged write.

**Tests** (`cmd/chaos/leader_kills_test.go`): the five rounds against real child processes with a
stand-in election (who is killed, the outage recorded before the kill and ended by the right line,
all nodes back before each proof); a node that does not catch up; an interrupt; no leader and two;
the scenario's own pass line; the report's rescues.

**What the Stage 2 run did not show.** All five kills passed, but no job was rescued, so the two
outage causes in check 5 were still covered only by unit tests. A lost poll needs the kill to land
between a dispatch committing and its reply. A lost report needs all 12 of a worker's tries to
fail: one succeeded on its 12th. Stage 4's 30 s outage forces lost reports, and its first run had
four. Nothing planned forces a lost poll.

### Stage 3: `follower-kill`

This is the only scenario that restarts a node from a snapshot, so it waits for one first.

- Wait until a follower's own log says `snapshot complete up to`. Kill that follower, leave it down
  20 s, restart it, `proveCaughtUp`.
- **Timing.** 600 jobs write about 1,800 entries. The 1024th should come roughly 105 s after
  submission and the snapshot within 60 s of that, out of a run of about 5 minutes. The wait is
  limited to 4 minutes after submission. If no follower has a snapshot by then, the run fails with
  that reason and kills nothing.
  In the Stage 3 run the first follower's snapshot came 105 s after submission, at index 1051, and
  the last job finished at 305 s.
- **Pass:** checks 1-5; `fsm: restored N job(s) from snapshot` in the follower's log after the
  restart; no new "became leader" or "lost leadership" line on any node; and jobs still completing
  while the follower was down.
  These are four unnumbered lines after the checks. "No new" counts from just before the kill to the
  end of the run, and matches only the coordinator's own lines: Raft's DEBUG lines also say "lost
  leadership", on followers that never led.
- **Report:** the snapshot index, the number of jobs restored and the catch-up time. As in Stage 2,
  measure catch-up from the restart, not from the time `proveCaughtUp` logs.
- As in Stage 2, if the cluster does not do its part the scenario stops and the checks still run. It
  also stops, having killed nothing, if every job finishes before a follower has a snapshot.
- A follower's death is not recorded as an outage, since the leader keeps its quorum. A rescue in
  this scenario would have no cause, and check 5 would fail it.

**Tests** (`cmd/chaos/follower_kill_test.go`): the scenario against real child processes (the leader's
own snapshot is ignored, the downtime, jobs completing meanwhile); no snapshot in time; the jobs
running out first; a node that does not catch up; an interrupt; each pass line failing alone, with
Raft's DEBUG line and the dead process's "restored" line both ignored.

### Stage 4: `quorum-loss`

F1 and F2 are the followers; S is the leader that survives.

1. **Kill F1 and F2** back to back, once a worker holds a job, and confirm both are gone. The outage
   check 5 uses starts just before the second kill, since the first leaves a quorum. The connection
   to S is opened before the kills, so the stray submit loses none of S's 500 ms lease to dialing.
2. **Stray submit, best effort.** At once, send S one submit with its own key, directly. It can't
   commit, so S should answer "not leader" when its lease runs out.
3. **Baseline.** After S logs "lost leadership" (limit 10 s), wait 1 s so entries already committed finish
   applying, then record S's rows and each worker log's length.
4. **Outage, 30 s from the second kill.** Send S a submit with a new key every 2 s. Compare S's
   rows with the baseline every second.
5. **Restart F1.** Probe both nodes until a write is acknowledged (limit 60 s), and report how long it
   took, to within a 0.1 s poll. It is not the failover time, which Stage 5 measures. The
   probe uses one new key of its own, never the stray's, which would spoil step 6.
6. **Resubmit every outage key and the stray's,** with single direct calls, so a client retry can't
   be mistaken for deduplication. If a call errors, repeat it until one succeeds. Then submit each
   key once more: it must return the same id with `deduplicated=true`.
7. **Restart F2,** then `proveCaughtUp` on all three.

- **Job ids:** the job behind each outage key, the stray and the recovery probe is added to
  `h.submitted` exactly once. Otherwise check 1 reports it as an unexpected job.
- **Stray submit,** judged only by its first resubmit, and never a reason to fail the run:

| First resubmit | Recorded as |
|---|---|
| Success, `deduplicated=true` | Landed: the entry was in S's log |
| Success, `deduplicated=false` | Missed |
| Error | Unknown: a later `deduplicated=true` could come from this resubmit |

"Landed" is a safe reading because F1 lacks the entry, so S refuses it a vote. S must win, and it
then commits the entry.

- **Pass:** checks 1-5; no submit sent after step 1 acknowledged during the outage; no "received
  job" or "acknowledged" line in any worker log between the baseline and F1's restart; S's rows
  unchanged from the baseline; writes resume with F1 back; exactly one row for each outage key, the
  stray and the probe.
- **Expected:** `CompleteJob` gives up at about 17 s, so jobs that finished in the outage are
  rescued and rerun, with one applied effect each. A completion caught in S's log may instead
  commit on recovery, leaving a COMPLETED job with no logged ack. Check 2 already notes that.
- The scenario's pass rules are six unnumbered lines after the checks. As in Stage 2, if the cluster
  does not do its part the scenario stops and the checks still run. Lines for parts it never reached
  are left out, and the first line fails with the reason.
- **Late reports.** Check 5 goes by when a worker started reporting. One that starts more than 2 s
  after the outage has ended, and still fails, matches no cause. It is unlikely here: work takes at
  most 3 s, so a job held when the quorum went starts reporting early in the outage, and is given up
  about 10 s before F1 restarts.

**Tests** (`cmd/chaos/quorum_loss_test.go`, `probe_test.go`): the scenario against real child processes
with a stand-in for the cluster's answers (who is killed and when, the outage's start and end, which
node each submit goes to, every job counted once); the stray landed, missed and unknown; each way the
cluster can misbehave failing the right lines and no others; no step-down; an interrupt; both outage
causes in check 5. Direct submits against a real gRPC server: one call each, no redirect followed, and
a node that comes back reached within 1 s.

**What the Stage 4 run showed.** All checks passed. The stray landed. None of the 15 submits sent
during the outage was acknowledged, and writes resumed 0.8 s after F1 restarted. All four jobs in
flight were rescued as lost reports, ran twice and applied once. Their workers gave up 11-12 s before
the outage ended, so no late report occurred. No poll was lost.

### Stage 5: `failover-time`

- Let the initial batch finish, so the 20 trials (`--trials`) run on a quiet cluster.
- Per trial:
  1. Open fresh connections to both followers and wait until they are ready.
  2. Start probing each survivor directly every 25 ms, resubmitting job 1's key and payload. Each has
     a loop of its own, so a slow answer from one cannot delay the other.
  3. Kill the leader. The clock starts just before the syscall, and the first success stops it. It
     must return job 1's id with `deduplicated=true`, for a probe sent after the kill.
  4. Restart the old node, `proveCaughtUp` on all three, then wait a random 1-5 s (seeded) before the
     next trial.
- The probes start before the kill, not after it, so the time the harness takes to confirm the death
  cannot hide the first write.
- A deduplicated submit still goes through `raft.Apply`, so it proves a commit without adding a
  job. The catch-up markers do add one job per trial, outside the timed window.
- A catch-up marker can still be running at the next kill. The report counts the jobs in flight.
- **Report:** every trial (when, old leader, new leader, time), then min, median and max. No trial is
  dropped or repeated. No write within 60 s, or a wrong answer to a probe, stops the trials and fails
  the run, and that trial stays in the table. Each trial also shows when the new leader's last refused
  probe was sent, which bounds how much the time overstates, and how often a survivor stood for
  election. The kill's wall-clock time allows a check against the coordinators' own logs.
- **What it measures:** a killed leader on one machine, light load, default Raft timeouts. The time
  includes the wait for the next probe, up to 25 ms, and that probe's own commit. Not a network
  partition, and not how long a worker takes to notice.
- **Pass:** checks 1-5, and one unnumbered line: every trial ran, ended in a committed write, and was
  followed by proof that all three nodes caught up.

**Tests** (`cmd/chaos/failover_time_test.go`): the trials against real child processes with a stand-in
election, whose own clock the measured times must match; a survivor that takes 20 s to answer delaying
nothing; a slow trial kept; no write, a wrong id, no deduplication, a write from before the kill, and
no catch-up, each stopping the trials; an interrupt; first jobs that never finish; the probe cadence;
the summary; the flags.

**What the Stage 5 runs showed.** Over 20 trials: min 1.312 s, median 2.016 s, max 2.781 s. A 3-trial
run before it gave 1.791, 2.544 and 2.320 s. All checks passed and no job was rescued.

- The 20 trials were compared with the coordinators' Raft logs, which have 1 ms timestamps. Each shows
  one election won, by the node that took the write, 18-39 ms before the acknowledgment. The last
  refused probe was sent 34-48 ms before it.
- The time is set by the second survivor to notice. The first asked for votes 1.04-2.10 s after the
  kill and was refused every time. The second noticed at 1.25-2.71 s, and the write followed within
  80 ms.
- The maximum is the slowest of 20, not a limit. Two survivors standing at once could split the vote
  and add another 1-2 s timeout. That did not happen here.

### Stage 6: long leader pause

- `leader-pause` gains `--leader-hold`, counted from the new election. The default stays 0, so the
  recorded control still means the same thing. This scenario uses `--leader-hold 15s`.
- **Which came first on waking (recorded, not judged):** log order would mislead, because the
  watchdog's warning prints only after its proposal is refused, which is after the step-down.
  - `could not requeue stale jobs` present: the watchdog acted while the node still thought it led.
  - Absent: the node stepped down first. This says nothing if the leader was stopped for less than
    the 10 s heartbeat timeout, as it is without the hold: no job can look stale by then. The report
    says "not tested".
  - Also record what caused the step-down (lease or newer term), and any `clearing log suffix`
    line, which shows entries the old leader wrote being discarded.
- **Pass:** checks 1-5, and no "requeued" or "PERMANENTLY_FAILED" line from the old leader after
  waking, unless it has since been elected again. Check 5 backs this up from replicated state: a
  requeue that did commit would be a rescue with no cause. The new rule is one unnumbered line after
  the checks, and applies without the hold too.
- "After waking" counts from the old leader's log length just before SIGCONT. Stopped, it cannot have
  written anything in between.
- The step-down's cause is read from the lines before its first "entering follower state". Raft's main
  thread logs an expired lease or a vote request with a newer term just before it steps down. "Peer
  has newer term" comes from another goroutine, so it counts only if neither of those is there.

**Tests** (`cmd/chaos/leader_pause_test.go`): the scenario against real processes, stopped for the whole
hold and resumed after it, with and without the flag; an interrupt during the hold, after which cleanup
can still resume the leader; each cause of a step-down; the watchdog first, last and not tested; the
pass line, with requeues before the pause and after a later election not counted; the flag.

**What the Stage 6 runs showed.** All checks passed in both, and no job was rescued.

- Without the hold, the control behaved as recorded before: stopped 2.5 s, lease expired, stepped
  down, nothing proposed.
- With it, the old leader was stopped 16.9 s. Its lease had expired, but its watchdog acted first and
  proposed a requeue. The proposal was refused inside that node and never written: no node logged a
  cleared log suffix. A written entry being discarded was first seen in the Stage 7 rehearsal, where
  the old leader's entry at index 18 was cleared from its log. No recorded run showed it.
- The three jobs it tried to requeue had finished under the new leader about 7 s earlier, and a
  committed requeue skips a job that is not RUNNING. The refusal itself is the evidence here. The pass
  line and check 5 would not have caught that requeue committing.

---

## 4. Evidence and results (Stage 7)

- Each scenario stage ends with one live run for review. The recorded runs are made at the end, on
  unchanged code: scenarios 1-4 and 6 three times each.
- **`failover-time` is already recorded:** the 20-trial run made in Stage 5, not a new one. It was the
  first 20-trial run, and the trial count was fixed in advance, so nothing was chosen after seeing a
  result. This holds as long as the measuring code does not change: `failover_time.go`, `probe.go`,
  and the kill in `spawn.go` and `procs.go`. If it does, the scenario is run again and both runs are
  reported.
- **The recorded `leader-pause` runs use longer jobs:** `--leader-hold 15s --work-min 25s --work-max 30s
  --jobs 9`. In Stage 6's run the jobs had finished before the old leader woke, so a requeue that
  wrongly committed would have changed nothing. At 25-30 s of work, the jobs in flight at the pause
  are still RUNNING when it wakes about 17 s later. A requeue that committed would then be a rescue
  with no cause, and fail check 5. One rehearsal with these flags comes first, and is reported as a
  rehearsal, not as a recorded run.
- **Three more `worker-kill` runs with `--kill-every 5s`,** besides the three at 10 s. Their purpose
  is to exercise the rescue cap and the "capped by the harness" path live, not to confirm the 48%
  estimate. The pass rules are the same, and they get their own rows in the results. If no run caps
  a job, the results say so. They are not rerun until one does.
- **Every recorded run is reported, including failures.** If one fails, find the cause first. After
  a fix, rerun all three of that scenario and keep the failed run in the write-up.
- `docs/CHAOS_RESULTS.md`: a table of scenario, run, seed, checks 1-5, scenario checks, kills,
  rescues by cause, reruns and capped jobs; the quorum-loss detail; all 20 failover trials. Numbers
  are copied from the saved raw output, not retyped.
- FINDINGS.md: any bug found, cause first. README: the new scenarios, the fifth check, a link to
  the results, and an updated "What's next".

## 5. Stages and verification

Every stage ends with `go build ./... && go vet ./... && go test -race ./...` and the live run
listed, then **stops for review** with the files to commit. What a live run will kill is stated
before it starts.

| Stage | Main files | Live run |
|---|---|---|
| 0a | `internal/queue`, `internal/client`, `coordinator/main.go`, tests, `FENCING_PLAN.md` | `none` |
| 0b | `cmd/chaos/spawn.go`, `procs.go`, `leader_pause.go`, `main.go`, `checks.go` | `none`, `leader-pause`, one-off smoke run |
| 0c | `cmd/chaos/rescues.go`, `checks.go`, `main.go`, `procs.go`, `leader_pause.go` | all four existing scenarios |
| 1 | `cmd/chaos/worker_kill.go`, `main.go`, `checks.go`, `rescues.go` | `worker-kill`; first a short one with `--jobs 60` |
| 2 | `cmd/chaos/leader_kills.go`, `main.go`, `checks.go`, `worker_kill.go` | `leader-kills` |
| 3 | `cmd/chaos/follower_kill.go`, `main.go`, `checks.go` | `follower-kill` |
| 4 | `cmd/chaos/quorum_loss.go`, `probe.go` (direct submits), `main.go`, `checks.go`, `leader_kills.go` | `quorum-loss` |
| 5 | `cmd/chaos/failover_time.go`, `probe.go`, `main.go`, `checks.go` | `failover-time --trials 3`, then 20 |
| 6 | `cmd/chaos/leader_pause.go`, `main.go`, `checks.go` | `leader-pause` with and without the hold |
| 7 | `docs/CHAOS_RESULTS.md`, `FINDINGS.md`, `README.md` | the recorded runs |

After every run, `stop-system.sh` must leave nothing behind: each PID that was in `.pids` is
confirmed gone, including replacements and restarted nodes. The harness checks this itself from 0b on.

## 6. Out of scope

- Network partitions between live nodes, disk faults and clock changes.
- Changing `MaxRescues`, adding backoff after a rescue, or tuning Raft and gRPC timeouts. If a run
  shows one of these matters, it goes in FINDINGS.md.
- Running these scenarios in CI: they take minutes and need fixed local ports.
