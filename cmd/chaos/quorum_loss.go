package main

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
)

// The quorum-loss scenario SIGKILLs both followers and leaves the leader, S,
// running alone. S cannot commit anything, so it has to step down, refuse every
// write and leave its rows alone. Once one follower is back, writes have to
// resume, and every submit that failed meanwhile has to be safe to repeat.

// quorumTimes are the scenario's waits, passed in so a test can shorten them.
type quorumTimes struct {
	down         time.Duration // from the second kill to the first restart
	stepDown     time.Duration // limit on S noticing it is alone; its lease is 500 ms
	settle       time.Duration // from S stepping down to the baseline
	submitEvery  time.Duration
	compareEvery time.Duration
	resume       time.Duration // limit on the first write after the restart
}

var defaultQuorumTimes = quorumTimes{
	down:         30 * time.Second,
	stepDown:     10 * time.Second,
	settle:       time.Second,
	submitEvery:  2 * time.Second,
	compareEvery: time.Second,
	resume:       electionTimeout,
}

// resubmitTimeout bounds how long one resubmit may go on failing once writes
// have resumed.
const resubmitTimeout = 30 * time.Second

// keyedSubmit is one submit sent while there was no quorum, and what happened
// when its key was sent again afterwards.
type keyedSubmit struct {
	key     string
	payload []byte
	at      time.Time     // when it was sent
	took    time.Duration // how long the answer took
	outage  answer

	resent bool
	first  answer // the first resubmit after recovery
	final  answer // the first resubmit that succeeded
	again  answer // one more after that
}

func newKeyedSubmit(payload string) *keyedSubmit {
	return &keyedSubmit{key: uuid.NewString(), payload: []byte(payload)}
}

// quorumLoss records what the quorum-loss scenario did, for the report.
type quorumLoss struct {
	survivor  *proc
	followers [2]*proc // in kill order; both set once the second is dead
	inFlight  []lease  // what workers held just before the first kill

	// leadership is how many leadership lines each coordinator log held before
	// the first kill.
	leadership map[string]int
	lost       string // S's "lost leadership" line

	stray   *keyedSubmit
	submits []*keyedSubmit // sent after the baseline

	baselineAt   time.Time // zero if S never stepped down
	baselineRows int
	compared     int      // times S's rows were read again
	changed      []string // how they first differed, if they ever did
	workerLines  []string // jobs received or reports acknowledged with no quorum

	restarted   [2]*proc
	restartedAt [2]time.Time // just before each was started again

	probeKey   string
	probeTries int
	probe      answer
	probeNode  string
	resumedAt  time.Time // zero if no write was acknowledged after F1's restart

	caughtUpAt time.Time // zero if that was never proved
	failed     string    // why the scenario stopped early, or ""
}

func (h *harness) runQuorumLoss(ctx context.Context) error {
	d := newDirect()
	defer d.Close()
	return h.loseQuorum(ctx, defaultQuorumTimes, d, h.proveCaughtUp)
}

// loseQuorum is runQuorumLoss with its times, its submits and the catch-up
// proof passed in. As in killLeaders, an error means the harness could not do
// its part. If the cluster did not do its part, the scenario stops and the
// checks still run.
func (h *harness) loseQuorum(ctx context.Context, tm quorumTimes, sub submitter,
	prove func(context.Context, ...string) error) error {
	ql := &quorumLoss{leadership: map[string]int{}}
	h.ql = ql
	stop := func(format string, args ...any) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		ql.failed = fmt.Sprintf(format, args...)
		h.logf("quorum-loss: %s", ql.failed)
		return nil
	}
	pause := func(until time.Time) error {
		_, err := waitFor(ctx, h.opt.poll, time.Until(until), func() bool { return false })
		return err
	}

	ok, err := waitFor(ctx, h.opt.poll, 30*time.Second, func() bool { return len(h.heldLeases()) > 0 })
	if err != nil {
		return err
	}
	if !ok {
		return errors.New("quorum-loss: no worker received a job within 30s")
	}

	// 1. Kill both followers.
	leader, err := h.waitForLeader(ctx, electionTimeout)
	if err != nil {
		return stop("before the kills: %v", err)
	}
	ql.survivor = leader
	// Connect now: the stray submit has S's 500 ms lease to land in.
	if err := sub.ready(ctx, leader.node); err != nil {
		return fmt.Errorf("quorum-loss: %w", err)
	}
	ql.stray = newKeyedSubmit("chaos-stray")
	for _, c := range h.cl.coords {
		ql.leadership[c.log] = len(leadershipLines(c.log))
	}
	var victims []*proc
	for _, c := range h.cl.coords {
		if c != leader {
			victims = append(victims, c)
		}
	}
	ql.inFlight = h.heldLeases()
	if _, err := h.kill(victims[0]); err != nil {
		return fmt.Errorf("quorum-loss: %w", err)
	}
	// The first kill leaves a quorum. The second is the one that ends it.
	h.startOutage(fmt.Sprintf("quorum lost, %s and %s killed", victims[0].node, victims[1].node))
	if _, err := h.kill(victims[1]); err != nil {
		return fmt.Errorf("quorum-loss: %w", err)
	}
	ql.followers = [2]*proc{victims[0], victims[1]}

	// 2. The stray submit, before S's lease runs out if possible.
	send := func(s *keyedSubmit) {
		s.at = time.Now()
		s.outage = sub.submit(ctx, leader.node, s.key, s.payload)
		s.took = time.Since(s.at)
	}
	send(ql.stray)
	h.logf("quorum-loss: %s and %s are dead, %s is alone with %d job(s) in flight", victims[0].node, victims[1].node,
		leader.node, len(ql.inFlight))
	h.logf("quorum-loss: stray submit, sent %.0f ms after the second kill, answered after %.0f ms: %s",
		ms(ql.stray.at.Sub(victims[1].killedAt)), ms(ql.stray.took), ql.stray.outage)

	// 3. The baseline.
	ok, err = waitFor(ctx, h.opt.poll, tm.stepDown, func() bool {
		for _, l := range h.newLeadershipLines(leader) {
			if strings.Contains(l, lostLeadership) {
				ql.lost = l
				return true
			}
		}
		return false
	})
	if err != nil {
		return err
	}
	if !ok {
		return stop("%s did not step down within %s of losing its quorum", leader.node, tm.stepDown)
	}
	// Entries already committed may still be applying, and their answers still
	// on the way to the workers.
	if err := pause(time.Now().Add(tm.settle)); err != nil {
		return err
	}
	baseline, err := snapshot(dbPath(h.root, leader.node))
	if err != nil {
		return fmt.Errorf("quorum-loss: baseline of %s: %w", leader.node, err)
	}
	logAt := map[*proc]int{}
	for _, w := range h.cl.workers {
		logAt[w] = len(readLines(w.log))
	}
	ql.baselineAt, ql.baselineRows = time.Now(), len(baseline)
	h.logf("quorum-loss: %s stepped down; baseline taken: %d rows", leader.node, len(baseline))

	// 4. The outage.
	compare := func() {
		ql.compared++
		rows, err := snapshot(dbPath(h.root, leader.node))
		if len(ql.changed) > 0 {
			return // the first difference is the one to read
		}
		if err != nil {
			ql.changed = []string{fmt.Sprintf("%s  cannot read %s's database: %v", h.at(time.Now().UnixNano()), leader.node, err)}
		} else if diff := diffRows(baseline, rows); len(diff) > 0 {
			ql.changed = append([]string{h.at(time.Now().UnixNano()) + "  (reference = baseline, other = now)"}, diff...)
		}
	}
	end := victims[1].killedAt.Add(tm.down)
	nextSubmit, nextCompare := ql.baselineAt, ql.baselineAt.Add(tm.compareEvery)
	for time.Now().Before(end) {
		if !time.Now().Before(nextSubmit) {
			s := newKeyedSubmit(fmt.Sprintf("chaos-outage-%02d", len(ql.submits)+1))
			send(s)
			ql.submits = append(ql.submits, s)
			nextSubmit = nextSubmit.Add(tm.submitEvery)
		}
		if !time.Now().Before(nextCompare) {
			compare()
			nextCompare = nextCompare.Add(tm.compareEvery)
		}
		until := end
		for _, t := range []time.Time{nextSubmit, nextCompare} {
			if t.Before(until) {
				until = t
			}
		}
		if err := pause(until); err != nil {
			return err
		}
	}
	compare()
	for _, w := range h.cl.workers {
		for i, l := range linesFrom(w.log, logAt[w]) {
			if strings.Contains(l, "worker: received job") || strings.Contains(l, "worker: coordinator acknowledged") {
				ql.workerLines = append(ql.workerLines, fmt.Sprintf("%s line %d: %s", h.rel(w.log), logAt[w]+i+1, l))
			}
		}
	}
	h.logf("quorum-loss: %d submits sent to %s during the outage, %d acknowledged; its rows were compared %d times, changed: %t",
		len(ql.submits), leader.node, len(ql.ackedInOutage()), ql.compared, len(ql.changed) > 0)

	// 5. Bring the first follower back and wait for a write.
	restart := func(i int) error {
		ql.restartedAt[i] = time.Now()
		var err error
		if ql.restarted[i], err = h.restartCoordinator(victims[i].node); err != nil {
			return fmt.Errorf("quorum-loss: %w", err)
		}
		return nil
	}
	if err := restart(0); err != nil {
		return err
	}
	ql.probeKey = uuid.NewString()
	nodes := []string{leader.node, victims[0].node}
	ok, err = waitFor(ctx, h.opt.poll, tm.resume, func() bool {
		for _, n := range nodes {
			ql.probeTries++
			if ql.probe = sub.submit(ctx, n, ql.probeKey, []byte("chaos-probe")); ql.probe.err == nil {
				ql.probeNode, ql.resumedAt = n, time.Now()
				return true
			}
		}
		return false
	})
	if err != nil {
		return err
	}
	if !ok {
		return stop("no write acknowledged within %s of restarting %s: %v", tm.resume, victims[0].node, ql.probe.err)
	}
	h.submitted = append(h.submitted, ql.probe.id)
	h.logf("quorum-loss: writes resumed %.1fs after %s restarted (acknowledged by %s, try %d)",
		ql.resumedAt.Sub(ql.restartedAt[0]).Seconds(), victims[0].node, ql.probeNode, ql.probeTries)

	// 6. Send every key again, and then once more.
	if ql.probeNode == nodes[1] {
		nodes[0], nodes[1] = nodes[1], nodes[0]
	}
	for _, s := range ql.allSubmits() {
		if err := h.resubmit(ctx, sub, nodes, s); err != nil {
			return stop("%v", err)
		}
	}
	h.logf("quorum-loss: resubmitted %d outage keys and the stray's, twice each; the stray submit: %s",
		len(ql.submits), ql.strayVerdict())

	// 7. Bring the second follower back.
	if err := restart(1); err != nil {
		return err
	}
	if err := prove(ctx, nodeIDs...); err != nil {
		return stop("not every node caught up: %v", err)
	}
	ql.caughtUpAt = time.Now()
	h.logf("quorum-loss: all nodes caught up %.1fs after %s restarted",
		ql.caughtUpAt.Sub(ql.restartedAt[1]).Seconds(), victims[1].node)
	return nil
}

// resubmit sends s's key in single calls until one succeeds, records the job
// behind it as submitted, and sends the key once more.
func (h *harness) resubmit(ctx context.Context, sub submitter, nodes []string, s *keyedSubmit) error {
	next := 0
	untilOK := func(first *answer) (answer, error) {
		var a answer
		tries := 0
		ok, err := waitFor(ctx, h.opt.poll, resubmitTimeout, func() bool {
			a = sub.submit(ctx, nodes[next], s.key, s.payload)
			if tries++; tries == 1 && first != nil {
				*first = a
			}
			if a.err != nil {
				next = (next + 1) % len(nodes) // leadership may have moved
			}
			return a.err == nil
		})
		if err == nil && !ok {
			err = fmt.Errorf("resubmitting %s failed for %s: %w", s.payload, resubmitTimeout, a.err)
		}
		return a, err
	}

	s.resent = true
	var err error
	if s.final, err = untilOK(&s.first); err != nil {
		return err
	}
	h.submitted = append(h.submitted, s.final.id)
	s.again, err = untilOK(nil)
	return err
}

// allSubmits returns every submit sent without a quorum, the stray first.
func (ql *quorumLoss) allSubmits() []*keyedSubmit {
	return append([]*keyedSubmit{ql.stray}, ql.submits...)
}

// ackedInOutage returns the submits acknowledged although nothing could commit.
func (ql *quorumLoss) ackedInOutage() []*keyedSubmit {
	var out []*keyedSubmit
	for _, s := range ql.allSubmits() {
		if s.outage.err == nil {
			out = append(out, s)
		}
	}
	return out
}

// strayVerdict says whether the stray submit reached S's log before S stepped
// down. Only its first resubmit can tell. Landing depends on timing, so this is
// never a reason to fail the run.
func (ql *quorumLoss) strayVerdict() string {
	switch s := ql.stray; {
	case !s.resent:
		return "unknown: never resubmitted"
	case s.first.err != nil:
		return fmt.Sprintf("unknown: its first resubmit failed (%v)", s.first.err)
	case s.first.dedup:
		return "landed: the entry was in the survivor's log and committed on recovery"
	default:
		return "missed: the survivor never logged the entry"
	}
}

func (a answer) String() string {
	if a.err != nil {
		return "refused: " + a.err.Error()
	}
	return fmt.Sprintf("ACKNOWLEDGED id=%s deduplicated=%t", a.id, a.dedup)
}

func ms(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }

// newLeadershipLines returns c's leadership lines since just before the kills.
func (h *harness) newLeadershipLines(c *proc) []string {
	lines := leadershipLines(c.log)
	return lines[min(h.ql.leadership[c.log], len(lines)):]
}

// reportQuorumLoss prints the scenario's timeline, and every rescue.
func (h *harness) reportQuorumLoss(st *state) {
	if h.ql == nil {
		return
	}
	fmt.Println()
	for _, l := range h.quorumLossReport(st) {
		fmt.Println(l)
	}
}

func (h *harness) quorumLossReport(st *state) []string {
	ql := h.ql
	out := []string{"Scenario evidence (quorum-loss):"}
	addf := func(format string, args ...any) { out = append(out, "  "+fmt.Sprintf(format, args...)) }
	when := func(t time.Time) string { return h.at(t.UnixNano()) }

	if ql.followers[1] == nil {
		addf("%s", ql.failed)
		return out
	}
	s, f1, f2 := ql.survivor, ql.followers[0], ql.followers[1]
	addf("%s  SIGKILL follower %s pid=%d", when(f1.killedAt), f1.node, f1.pid)
	addf("%s  SIGKILL follower %s pid=%d; %s pid=%d is alone, %d job(s) in flight %v", when(f2.killedAt),
		f2.node, f2.pid, s.node, s.pid, len(ql.inFlight), ql.inFlight)
	addf("%s  stray submit to %s, %.0f ms after the second kill; after %.0f ms: %s", when(ql.stray.at), s.node,
		ms(ql.stray.at.Sub(f2.killedAt)), ms(ql.stray.took), ql.stray.outage)
	if ql.lost != "" {
		addf("%s stepped down: %s", s.node, strings.TrimSpace(ql.lost))
	}
	if !ql.baselineAt.IsZero() {
		addf("%s  baseline: %d rows on %s, compared %d times until the restart", when(ql.baselineAt), ql.baselineRows, s.node, ql.compared)
		answers := map[string]int{}
		var order []string
		for _, x := range ql.submits {
			a := x.outage.String()
			if answers[a]++; answers[a] == 1 {
				order = append(order, a)
			}
		}
		addf("submits sent to %s during the outage: %d", s.node, len(ql.submits))
		for _, a := range order {
			addf("  %d %s", answers[a], a)
		}
	}
	if ql.restarted[0] != nil {
		addf("%s  restarted %s pid=%d, %.1fs after the second kill", when(ql.restartedAt[0]), f1.node, ql.restarted[0].pid,
			ql.restartedAt[0].Sub(f2.killedAt).Seconds())
		if ql.resumedAt.IsZero() {
			addf("no write was acknowledged after that")
		} else {
			addf("%s  first write acknowledged, by %s, %.1fs after that restart (try %d)", when(ql.resumedAt), ql.probeNode,
				ql.resumedAt.Sub(ql.restartedAt[0]).Seconds(), ql.probeTries)
		}
	}
	if ql.stray.resent {
		sent, dedup := 0, 0
		for _, x := range ql.submits {
			if x.resent {
				sent++
			}
			if x.first.err == nil && x.first.dedup {
				dedup++
			}
		}
		addf("stray submit: %s", ql.strayVerdict())
		addf("outage keys resubmitted: %d, of which %d already had a job", sent, dedup)
	}
	if ql.restarted[1] != nil {
		addf("%s  restarted %s pid=%d, %.1fs after it was killed", when(ql.restartedAt[1]), f2.node, ql.restarted[1].pid,
			ql.restartedAt[1].Sub(f2.killedAt).Seconds())
		if ql.caughtUpAt.IsZero() {
			addf("catch-up: not proved")
		} else {
			addf("catch-up: all nodes %.1fs from that restart", ql.caughtUpAt.Sub(ql.restartedAt[1]).Seconds())
		}
	}
	addf("leadership lines since the first kill:")
	for _, c := range h.cl.coords {
		for _, l := range h.newLeadershipLines(c) {
			addf("  %s %s", c.node, strings.TrimSpace(l))
		}
	}
	for _, l := range h.rescueReport(st) {
		addf("%s", l)
	}
	return out
}

// checkQuorumLoss: nothing was written without a quorum, writes came back with
// one, and every submit that failed meanwhile led to exactly one job. A check
// whose part of the scenario was never reached is left out; the first one says
// why, and fails.
func (h *harness) checkQuorumLoss(st *state) []result {
	ql := h.ql
	var out []result
	add := func(name string) *result {
		out = append(out, result{name: name, pass: true, extra: true})
		return &out[len(out)-1]
	}
	fail := func(r *result, format string, args ...any) {
		r.pass = false
		r.addf(format, args...)
	}

	r := add("both followers were killed, restarted and caught up")
	if ql.failed != "" {
		fail(r, "%s", ql.failed)
	} else if ql.caughtUpAt.IsZero() {
		fail(r, "catch-up not proved")
	}
	if ql.baselineAt.IsZero() {
		return out
	}

	r = add("no submit was acknowledged without a quorum")
	acked := ql.ackedInOutage()
	r.addf("%d submits sent, and the stray; %d acknowledged", len(ql.submits), len(acked))
	if len(ql.submits) == 0 {
		fail(r, "no submit was sent during the outage, so nothing was tested")
	}
	for _, s := range acked {
		fail(r, "%s  %s key=%s: %s", h.at(s.at.UnixNano()), s.payload, s.key, s.outage)
	}

	r = add("no worker received a job or an acknowledgment without a quorum")
	for _, l := range ql.workerLines {
		fail(r, "%s", l)
	}

	r = add("the survivor's rows did not change without a quorum")
	r.addf("%s: %d rows, compared with the baseline %d times", ql.survivor.node, ql.baselineRows, ql.compared)
	if ql.compared == 0 {
		fail(r, "never compared")
	}
	for _, l := range ql.changed {
		fail(r, "%s", l)
	}

	if ql.restarted[0] == nil {
		return out
	}
	r = add("writes resumed with one follower back")
	if ql.resumedAt.IsZero() {
		fail(r, "no write was acknowledged after %s restarted", ql.followers[0].node)
		return out
	}
	r.addf("acknowledged by %s %.1fs after %s restarted", ql.probeNode, ql.resumedAt.Sub(ql.restartedAt[0]).Seconds(), ql.followers[0].node)

	r = add("exactly one job for each outage key, the stray's and the probe's")
	byKey := map[string][]string{}
	for _, j := range st.ref {
		byKey[j.Key] = append(byKey[j.Key], j.ID)
	}
	one := func(name string, key, id string) {
		if ids := byKey[key]; len(ids) != 1 || ids[0] != id {
			fail(r, "%s key=%s: rows %v, want only %s", name, key, ids, id)
		}
	}
	for _, s := range ql.allSubmits() {
		name := string(s.payload)
		if !s.resent || s.final.id == "" {
			fail(r, "%s key=%s was never resubmitted successfully", name, s.key)
			continue
		}
		if s.again.err != nil || s.again.id != s.final.id || !s.again.dedup {
			fail(r, "%s key=%s: resubmitted as job %s, then once more: %s; want the same id, deduplicated=true",
				name, s.key, s.final.id, s.again)
		}
		one(name, s.key, s.final.id)
	}
	one("chaos-probe", ql.probeKey, ql.probe.id)
	r.addf("%d keys checked against %s's rows", len(ql.submits)+2, st.refNode)
	return out
}
