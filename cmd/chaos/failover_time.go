package main

import (
	"context"
	"fmt"
	"math/rand"
	"sort"
	"strings"
	"time"
)

// The failover-time scenario measures how long the cluster goes without
// accepting a write when its leader is SIGKILLed. Each trial kills the leader,
// probes both survivors until one acknowledges a write, brings the old node
// back, and proves all three nodes caught up before the next.
//
// A probe resubmits job 1 with its own key. Deduplication happens when the
// entry is applied, so its acknowledgment still proves a commit, but it adds no
// job.

const (
	probeEvery = 25 * time.Millisecond
	// writeTimeout bounds how long after the kill the first write may take.
	writeTimeout = 60 * time.Second
	// A trial starts at a random moment, so that kills do not fall in step with
	// anything periodic in the cluster.
	minTrialGap = 1 * time.Second
	maxTrialGap = 5 * time.Second
)

// dialer opens fresh connections for one trial, and returns how to close them.
type dialer func() (sub submitter, closeAll func() error)

// failoverTime records what the failover-time scenario did, for the report.
type failoverTime struct {
	want   int
	trials []*failoverTrial // every kill, in order
	failed string           // why the trials stopped early, or ""
}

// failoverTrial is one kill and the first write after it.
type failoverTrial struct {
	old      *proc
	inFlight int // jobs workers held just before the kill
	campaign int // times a survivor stood for election before the write

	write probeResult   // node is "" if no write was acknowledged
	took  time.Duration // from just before the kill to the acknowledgment

	restartedAt time.Time // just before the old node was started again
	caughtUpAt  time.Time // zero if that was never proved
}

// probeResult is how probing one node ended.
type probeResult struct {
	node  string // "" if it never acknowledged a write
	tries int
	// refusedAt is when the last refused probe was sent, or zero. A write could
	// not have been accepted by this node before then.
	refusedAt     time.Time
	sentAt, gotAt time.Time // the acknowledged probe
	answer        answer    // the acknowledgment, or the last refusal
}

func (h *harness) runFailoverTime(ctx context.Context) error {
	return h.timeFailovers(ctx, writeTimeout, newTrialGaps(h.opt.seed), func() (submitter, func() error) {
		d := newDirect()
		return d, d.Close
	}, h.proveCaughtUp)
}

// newTrialGaps returns a source of waits between trials, fixed by seed.
func newTrialGaps(seed int64) func() time.Duration {
	rng := rand.New(rand.NewSource(seed))
	return func() time.Duration {
		return minTrialGap + time.Duration(rng.Float64()*float64(maxTrialGap-minTrialGap))
	}
}

// timeFailovers is runFailoverTime with its limit, its waits, its connections
// and the catch-up proof passed in. As in killLeaders, an error means the
// harness could not do its part. If the cluster did not do its part, the trials
// stop and the checks still run. No trial is ever dropped or repeated.
func (h *harness) timeFailovers(ctx context.Context, limit time.Duration, gap func() time.Duration, dial dialer,
	prove func(context.Context, ...string) error) error {
	ft := &failoverTime{want: h.opt.trials}
	h.ft = ft
	stop := func(format string, args ...any) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		ft.failed = fmt.Sprintf(format, args...)
		h.logf("failover-time: %s; no more trials", ft.failed)
		return nil
	}

	h.logf("failover-time: seed=%d; waiting for the first %d jobs to finish", h.opt.seed, len(h.submitted))
	ok, err := waitFor(ctx, h.opt.poll, time.Until(h.submittedAt.Add(h.opt.deadline)), h.jobsTerminal)
	if err != nil {
		return err
	}
	if !ok {
		return stop("the first jobs did not finish within %s", h.opt.deadline)
	}

	for n := 1; n <= ft.want; n++ {
		if n > 1 {
			if _, err := waitFor(ctx, h.opt.poll, gap(), func() bool { return false }); err != nil {
				return err
			}
		}
		leader, err := h.waitForLeader(ctx, electionTimeout)
		if err != nil {
			return stop("before trial %d: %v", n, err)
		}
		t := &failoverTrial{old: leader, inFlight: len(h.heldLeases())}
		if err := h.timeFailover(ctx, t, n, limit, dial); err != nil {
			return fmt.Errorf("failover-time: trial %d: %w", n, err)
		}
		ft.trials = append(ft.trials, t) // whatever its time
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if t.write.node == "" {
			return stop("trial %d: no write acknowledged within %s of killing %s: %v", n, limit, leader.node, t.write.answer.err)
		}
		h.logf("failover-time: trial %d of %d: %s killed, first write acknowledged by %s after %.3fs",
			n, ft.want, leader.node, t.write.node, t.took.Seconds())
		if problem := t.problem(h.submitted[0]); problem != "" {
			return stop("trial %d: %s", n, problem)
		}

		t.restartedAt = time.Now()
		if _, err := h.restartCoordinator(leader.node); err != nil {
			return fmt.Errorf("failover-time: %w", err)
		}
		if err := prove(ctx, nodeIDs...); err != nil {
			return stop("trial %d: not every node caught up: %v", n, err)
		}
		t.caughtUpAt = time.Now()
	}
	return nil
}

// timeFailover kills t's leader and times the first write after it.
//
// Each survivor is probed in a loop of its own, so a slow answer from one cannot
// delay the other. The loops start before the kill: they are then already
// running at whatever moment a survivor takes over, however long the harness
// takes to confirm that the leader is gone.
func (h *harness) timeFailover(ctx context.Context, t *failoverTrial, n int, limit time.Duration, dial dialer) error {
	sub, closeAll := dial()
	defer closeAll()
	var survivors []string
	for _, c := range h.cl.coords {
		if c == t.old {
			continue
		}
		if err := sub.ready(ctx, c.node); err != nil {
			return err
		}
		survivors = append(survivors, c.node)
	}

	h.startOutage(fmt.Sprintf("leader %s killed (trial %d)", t.old.node, n))
	probing, cancel := context.WithCancel(ctx)
	defer cancel()
	results := make(chan probeResult, len(survivors))
	for _, node := range survivors {
		go func() { results <- probeUntilWritten(probing, sub, node, h.firstKey, h.firstPayload) }()
	}
	collect := func() []probeResult {
		cancel()
		var out []probeResult
		for len(out) < len(survivors) {
			out = append(out, <-results)
		}
		return out
	}

	killedAt, err := h.kill(t.old)
	if err != nil {
		collect()
		return err
	}

	// The first loop to end has an acknowledgment, unless ctx was cancelled.
	timer := time.NewTimer(time.Until(killedAt.Add(limit)))
	defer timer.Stop()
	select {
	case r := <-results:
		results <- r // put back for collect; there is room, since it was just taken
	case <-timer.C:
	}
	for _, r := range collect() {
		switch {
		case r.node == "":
			if t.write.node == "" {
				t.write.answer = r.answer
			}
		case t.write.node == "" || r.gotAt.Before(t.write.gotAt):
			t.write = r
		}
	}
	if t.write.node != "" {
		t.took = t.write.gotAt.Sub(killedAt)
	}
	logAt := h.outages[len(h.outages)-1].logAt
	for _, c := range h.cl.coords {
		if c == t.old {
			continue
		}
		for _, l := range linesFrom(c.log, logAt[c.log]) {
			if strings.Contains(l, "raft: entering candidate state") {
				t.campaign++
			}
		}
	}
	return nil
}

// probeUntilWritten submits to node every probeEvery until it acknowledges one
// or ctx is cancelled. A probe that takes longer than that delays the next one
// to this node, and is followed at once.
func probeUntilWritten(ctx context.Context, sub submitter, node, key string, payload []byte) probeResult {
	var r probeResult
	tick := time.NewTicker(probeEvery)
	defer tick.Stop()
	for {
		sent := time.Now()
		a := sub.submit(ctx, node, key, payload)
		got := time.Now()
		if a.err == nil {
			r.tries++
			r.node, r.sentAt, r.gotAt, r.answer = node, sent, got, a
			return r
		}
		if ctx.Err() != nil {
			return r // the answer is our own cancellation
		}
		r.tries++
		r.refusedAt, r.answer = sent, a
		select {
		case <-ctx.Done():
			return r
		case <-tick.C:
		}
	}
}

// problem says why t's time cannot be trusted, or "". job1 is the job the
// probes resubmit.
func (t *failoverTrial) problem(job1 string) string {
	a := t.write.answer
	switch {
	case t.write.node == "":
		return "no write was acknowledged"
	case t.write.sentAt.Before(t.old.killedAt):
		return fmt.Sprintf("%s acknowledged a write sent before the kill, so %s was not the only leader", t.write.node, t.old.node)
	case a.id != job1 || !a.dedup:
		return fmt.Sprintf("the probe returned job %s deduplicated=%t, want job 1 (%s) deduplicated=true", a.id, a.dedup, job1)
	}
	return ""
}

// summary returns the shortest, median and longest time to a write, and how
// many trials it covers.
func (ft *failoverTime) summary() (lo, median, hi time.Duration, n int) {
	var ds []time.Duration
	for _, t := range ft.trials {
		if t.write.node != "" {
			ds = append(ds, t.took)
		}
	}
	if n = len(ds); n == 0 {
		return 0, 0, 0, 0
	}
	sort.Slice(ds, func(i, j int) bool { return ds[i] < ds[j] })
	return ds[0], (ds[(n-1)/2] + ds[n/2]) / 2, ds[n-1], n
}

// reportFailoverTime prints every trial, then the summary.
func (h *harness) reportFailoverTime(st *state) {
	if h.ft == nil {
		return
	}
	fmt.Println()
	for _, l := range h.failoverTimeReport(st) {
		fmt.Println(l)
	}
}

func (h *harness) failoverTimeReport(st *state) []string {
	ft := h.ft
	out := []string{fmt.Sprintf("Scenario evidence (failover-time), seed=%d:", h.opt.seed)}
	addf := func(format string, args ...any) { out = append(out, "  "+fmt.Sprintf(format, args...)) }

	addf("killed at: wall clock, to compare with the coordinators' own logs")
	addf("time: from just before SIGKILL to the first acknowledged write")
	addf("last refusal: when the last probe that node refused was sent; the write became possible after it")
	addf("campaigns: times a survivor stood for election before the write")
	addf("%-5s  %-12s  %-10s  %-10s  %-9s  %-12s  %-6s  %-9s  %-9s  %s",
		"trial", "killed at", "old leader", "new leader", "time", "last refusal", "probes", "campaigns", "in flight", "caught up")
	for i, t := range ft.trials {
		next, took, refused := "none", "NO WRITE", "-"
		if t.write.node != "" {
			next, took = t.write.node, fmt.Sprintf("%.3fs", t.took.Seconds())
			if !t.write.refusedAt.IsZero() {
				refused = fmt.Sprintf("%.3fs", t.write.refusedAt.Sub(t.old.killedAt).Seconds())
			}
		}
		caught := "not proved"
		if !t.caughtUpAt.IsZero() {
			caught = fmt.Sprintf("%.1fs after its restart", t.caughtUpAt.Sub(t.restartedAt).Seconds())
		}
		addf("%-5d  %-12s  %-10s  %-10s  %-9s  %-12s  %-6d  %-9d  %-9d  %s", i+1, t.old.killedAt.Format("15:04:05.000"),
			t.old.node, next, took, refused, t.write.tries, t.campaign, t.inFlight, caught)
	}
	lo, median, hi, n := ft.summary()
	if n > 0 {
		addf("%d trial(s): min %.3fs, median %.3fs, max %.3fs", n, lo.Seconds(), median.Seconds(), hi.Seconds())
	}
	if missing := len(ft.trials) - n; missing > 0 {
		addf("NOT in those figures: %d trial(s) with no write at all", missing)
	}
	if ft.failed != "" {
		addf("stopped early: %s", ft.failed)
	}
	for _, l := range h.rescueReport(st) {
		addf("%s", l)
	}
	return out
}

// checkFailoverTime: every planned trial ran, each ended in a write that proves
// a commit, and the old node was proved caught up before the next.
func (h *harness) checkFailoverTime() result {
	ft := h.ft
	r := result{name: fmt.Sprintf("%d failovers timed, each to a committed write, every node caught up after each", ft.want),
		pass: true, extra: true}
	fail := func(format string, args ...any) {
		r.pass = false
		r.addf(format, args...)
	}
	if ft.failed != "" {
		fail("stopped early: %s", ft.failed)
	}
	if n := len(ft.trials); n != ft.want {
		fail("%d of %d trials ran", n, ft.want)
	}
	for i, t := range ft.trials {
		if p := t.problem(h.submitted[0]); p != "" {
			fail("trial %d: %s", i+1, p)
		} else if t.caughtUpAt.IsZero() {
			fail("trial %d: catch-up not proved", i+1)
		}
	}
	return r
}
