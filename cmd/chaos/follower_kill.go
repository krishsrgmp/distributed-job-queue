package main

import (
	"context"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"

	pb "job-queue/proto"
)

// The follower-kill scenario SIGKILLs a follower that has taken a snapshot,
// leaves it down for a while, and starts it again. The node has to restore its
// state from the snapshot and replay the rest of the log, and the two nodes
// still up have to carry on under the same leader. No other scenario runs long
// enough to restart a node from a snapshot.

const (
	followerDown = 20 * time.Second
	// snapshotWait is how long after submission a follower may take to have a
	// snapshot. A node takes one after 1024 log entries, checking every 30-60 s.
	snapshotWait = 4 * time.Minute
)

var (
	snapshotRe = regexp.MustCompile(`raft: snapshot complete up to: index=(\d+)`)
	restoredRe = regexp.MustCompile(`fsm: restored (\d+) job\(s\) from snapshot`)
)

// followerKill records what the follower-kill scenario did, for the report.
type followerKill struct {
	leader *proc
	victim *proc // the follower that was killed; nil if none was
	index  string
	taken  string // the victim's "snapshot complete" line

	// leadership is how many leadership lines each coordinator log held before
	// the kill.
	leadership map[string]int

	restarted   *proc
	restartedAt time.Time // just before it was started again
	caughtUpAt  time.Time // zero if that was never proved

	// Jobs COMPLETED in the leader's database once the follower was gone, and
	// just before it was started again.
	doneAtKill, doneAtRestart int

	failed string // why the scenario stopped early, or ""
}

func (h *harness) runFollowerKill(ctx context.Context) error {
	return h.killFollower(ctx, h.submittedAt.Add(snapshotWait), followerDown, h.proveCaughtUp)
}

// killFollower is runFollowerKill with its times and the catch-up proof passed
// in. As in killLeaders, an error means the harness could not do its part. If
// the cluster did not do its part, the scenario stops and the checks still run.
func (h *harness) killFollower(ctx context.Context, snapshotBy time.Time, down time.Duration,
	prove func(context.Context, ...string) error) error {
	fk := &followerKill{}
	h.fk = fk
	stop := func(format string, args ...any) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		fk.failed = fmt.Sprintf(format, args...)
		h.logf("follower-kill: %s", fk.failed)
		return nil
	}

	// 1. Wait for a follower to have a snapshot.
	h.logf("follower-kill: waiting up to %s for a follower to take a snapshot", time.Until(snapshotBy).Round(time.Second))
	finished := false
	_, err := waitFor(ctx, h.opt.poll, time.Until(snapshotBy), func() bool {
		// Counted before asking who leads, so that no change after that answer
		// can be missed.
		lines := map[string]int{}
		for _, c := range h.cl.coords {
			lines[c.log] = len(leadershipLines(c.log))
		}
		leader, err := h.currentLeader()
		if err != nil {
			return false
		}
		for _, c := range h.liveCoords() {
			if index, line := lastSnapshot(c); c != leader && line != "" {
				fk.leader, fk.victim, fk.index, fk.taken, fk.leadership = leader, c, index, line, lines
				return true
			}
		}
		finished = h.jobsTerminal()
		return finished
	})
	if err != nil {
		return err
	}
	if fk.victim == nil {
		if finished {
			return stop("every job finished before any follower had a snapshot; killed nothing")
		}
		return stop("no follower had a snapshot %s after submission; killed nothing",
			time.Since(h.submittedAt).Round(time.Second))
	}
	h.logf("follower-kill: follower %s has a snapshot up to index %s, %.0fs after submission; %s leads",
		fk.victim.node, fk.index, time.Since(h.submittedAt).Seconds(), fk.leader.node)

	// 2. Kill it and leave it down.
	if _, err := h.kill(fk.victim); err != nil {
		return fmt.Errorf("follower-kill: %w", err)
	}
	if fk.doneAtKill, err = h.countCompleted(fk.leader.node); err != nil {
		return fmt.Errorf("follower-kill: %w", err)
	}
	h.logf("follower-kill: %s is down for %s", fk.victim.node, down)
	if _, err := waitFor(ctx, h.opt.poll, time.Until(fk.victim.killedAt.Add(down)), func() bool { return false }); err != nil {
		return err
	}
	if fk.doneAtRestart, err = h.countCompleted(fk.leader.node); err != nil {
		return fmt.Errorf("follower-kill: %w", err)
	}
	h.logf("follower-kill: %d jobs completed while it was down", fk.doneAtRestart-fk.doneAtKill)

	// 3. Bring it back.
	fk.restartedAt = time.Now()
	if fk.restarted, err = h.restartCoordinator(fk.victim.node); err != nil {
		return fmt.Errorf("follower-kill: %w", err)
	}
	if err := prove(ctx, nodeIDs...); err != nil {
		return stop("not every node caught up: %v", err)
	}
	fk.caughtUpAt = time.Now()
	h.logf("follower-kill: all nodes caught up %.1fs after %s restarted", fk.caughtUpAt.Sub(fk.restartedAt).Seconds(), fk.victim.node)
	return nil
}

// lastSnapshot returns the index and the line of the last snapshot c has taken
// since it started, or "" if it has none.
func lastSnapshot(c *proc) (index, line string) {
	for _, l := range linesFrom(c.log, c.logStart) {
		if m := snapshotRe.FindStringSubmatch(l); m != nil {
			index, line = m[1], l
		}
	}
	return index, line
}

// leadershipLines returns the lines in which a coordinator says it gained or
// lost leadership, numbered. Raft's own DEBUG lines also say "lost leadership",
// on nodes that never had it, so only the coordinator's count.
func leadershipLines(path string) []string {
	var out []string
	for i, l := range readLines(path) {
		if strings.Contains(l, becameLeader) || strings.Contains(l, lostLeadership) {
			out = append(out, fmt.Sprintf("%4d: %s", i+1, l))
		}
	}
	return out
}

func (h *harness) countCompleted(node string) (int, error) {
	rows, err := snapshot(dbPath(h.root, node))
	if err != nil {
		return 0, fmt.Errorf("read %s's database: %w", node, err)
	}
	n := 0
	for _, r := range rows {
		if r.Status == pb.JobStatus_COMPLETED {
			n++
		}
	}
	return n, nil
}

// restoredJobs returns how many jobs the restarted follower restored from a
// snapshot, and the line that says so, or "" if it has logged none. The log
// also holds the dead process's lines, which do not count.
func (fk *followerKill) restoredJobs() (int, string) {
	if fk.restarted == nil {
		return 0, ""
	}
	for _, l := range linesFrom(fk.restarted.log, fk.restarted.logStart) {
		if m := restoredRe.FindStringSubmatch(l); m != nil {
			n, _ := strconv.Atoi(m[1])
			return n, l
		}
	}
	return 0, ""
}

// reportFollowerKill prints the scenario's timeline.
func (h *harness) reportFollowerKill() {
	if h.fk == nil {
		return
	}
	fmt.Println()
	for _, l := range h.followerKillReport() {
		fmt.Println(l)
	}
}

func (h *harness) followerKillReport() []string {
	fk := h.fk
	out := []string{"Scenario evidence (follower-kill):"}
	addf := func(format string, args ...any) { out = append(out, "  "+fmt.Sprintf(format, args...)) }
	if fk.victim == nil {
		addf("%s", fk.failed)
		return out
	}
	addf("%s: %s", fk.victim.node, fk.taken)
	addf("%s  SIGKILL follower %s pid=%d, %.0fs after submission; leader is %s", h.at(fk.victim.killedAt.UnixNano()),
		fk.victim.node, fk.victim.pid, fk.victim.killedAt.Sub(h.submittedAt).Seconds(), fk.leader.node)
	if fk.restarted == nil {
		addf("%s was not restarted", fk.victim.node)
		return out
	}
	addf("%s  restarted %s pid=%d after %.1fs down; jobs completed meanwhile: %d", h.at(fk.restartedAt.UnixNano()),
		fk.victim.node, fk.restarted.pid, fk.restartedAt.Sub(fk.victim.killedAt).Seconds(), fk.doneAtRestart-fk.doneAtKill)
	addf("snapshot index: %s", fk.index)
	if n, line := fk.restoredJobs(); line != "" {
		addf("jobs restored from it: %d (%s)", n, line)
	} else {
		addf("jobs restored from it: none logged")
	}
	if fk.caughtUpAt.IsZero() {
		addf("catch-up: not proved")
	} else {
		addf("catch-up: %.1fs from the restart", fk.caughtUpAt.Sub(fk.restartedAt).Seconds())
	}
	return out
}

// checkFollowerKill: the follower came back from its snapshot, and the cluster
// carried on without it under the same leader.
func (h *harness) checkFollowerKill() []result {
	fk := h.fk
	back := result{name: "a follower with a snapshot was killed, restarted and caught up", pass: true, extra: true}
	if fk.failed != "" {
		back.pass = false
		back.addf("%s", fk.failed)
	} else if fk.caughtUpAt.IsZero() {
		back.pass = false
		back.addf("catch-up not proved")
	}
	if fk.victim == nil {
		return []result{back} // nothing was killed, so there is nothing more to judge
	}

	restored := result{name: "it restored its jobs from the snapshot", pass: true, extra: true}
	if n, line := fk.restoredJobs(); line == "" {
		restored.pass = false
		restored.addf("no \"fsm: restored\" line in %s after the restart", h.rel(fk.victim.log))
	} else {
		restored.pass = n > 0
		restored.addf("%s", line)
	}

	leader := result{name: "leadership did not change after the kill", pass: true, extra: true}
	for _, c := range h.cl.coords {
		lines := leadershipLines(c.log)
		for _, l := range lines[min(fk.leadership[c.log], len(lines)):] {
			leader.pass = false
			leader.addf("%s: %s", c.node, strings.TrimSpace(l))
		}
	}

	working := result{name: "jobs kept completing while it was down", pass: fk.doneAtRestart > fk.doneAtKill, extra: true}
	working.addf("%s's database: %d COMPLETED after the kill, %d before the restart", fk.leader.node, fk.doneAtKill, fk.doneAtRestart)
	return []result{back, restored, leader, working}
}
