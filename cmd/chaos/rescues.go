package main

import (
	"fmt"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"job-queue/internal/queue"
	pb "job-queue/proto"
)

// Check 5: every heartbeat rescue is accounted for.
//
// The checks before it accept PERMANENTLY_FAILED as a valid end, and a rescue
// followed by a clean rerun as a clean run. So a healthy worker losing its job
// for no reason would pass them, as long as the cluster recovered. This check
// ties each rescue to something the harness did, using the logs as evidence,
// and fails on any it cannot tie.

// timeSlack is how far apart two times may be and still match. Coordinator and
// worker log lines have 1 s resolution. Lines in one log are ordered by
// position instead.
const timeSlack = 2 * time.Second

// A job orphaned by a lost dispatch is requeued this long after the election
// that restarted its deadline: the 10 s heartbeat timeout, plus up to one 5 s
// watchdog tick, plus room to commit.
const (
	minOrphanWait = 10 * time.Second
	maxOrphanWait = 20 * time.Second
)

type cause string

const (
	causeKilledHolding cause = "worker killed holding it"
	causeKilledMidPoll cause = "worker killed mid-poll"
	causePaused        cause = "worker paused holding it"
	causeLostPoll      cause = "poll reply lost in an outage"
	causeLostReport    cause = "report lost or late in an outage"
)

var allCauses = []cause{causeKilledHolding, causeKilledMidPoll, causePaused, causeLostPoll, causeLostReport}

// byHarness reports whether the harness took the worker away itself. Only these
// can excuse a job that hit the rescue cap.
func (c cause) byHarness() bool {
	return c == causeKilledHolding || c == causeKilledMidPoll || c == causePaused
}

// lease is one dispatch of one job.
type lease struct {
	job     string
	attempt int32
}

func (l lease) String() string { return fmt.Sprintf("%s attempt %d", short(l.job), l.attempt) }

// ── What the harness records as it injects faults ─────────────────────────────

// pause is one SIGSTOP the harness sent.
type pause struct {
	p     *proc
	at    time.Time
	lines int // how many lines p's log held once stopped
}

// outage is a period without a leader that the harness caused. It lasts until
// the next "became leader" line in any coordinator log. The logs' lengths at
// its start tell that line from an earlier election's: times alone could not,
// with an election and the next kill in the same second.
type outage struct {
	why   string
	from  time.Time
	logAt map[string]int // coordinator log path -> number of lines at the start
}

// startOutage records that the cluster is about to lose its leader or quorum.
// A scenario calls it just before the signal that does it.
func (h *harness) startOutage(why string) {
	o := outage{why: why, logAt: map[string]int{}}
	for _, c := range h.cl.coords {
		o.logAt[c.log] = len(readLines(c.log))
	}
	o.from = time.Now()
	h.outages = append(h.outages, o)
}

// ── What the logs say ─────────────────────────────────────────────────────────

var (
	logTimeRe      = regexp.MustCompile(`^(?:\[[0-9a-f]{8}\] )?(\d{4}/\d\d/\d\d \d\d:\d\d:\d\d) `)
	receivedRe     = regexp.MustCompile(`worker: received job id=(\S+) .*attempt=(\d+)$`)
	reportStartRe  = regexp.MustCompile(`worker: job id=(\S+) (?:completed successfully|FAILED)`)
	anyAckRe       = regexp.MustCompile(`worker: coordinator acknowledged (?:completion|failure) id=(\S+) attempt=(\d+)`)
	failAckRe      = regexp.MustCompile(`worker: coordinator acknowledged failure id=(\S+) attempt=(\d+)`)
	resolvedRe     = regexp.MustCompile(`worker: job id=(\S+) attempt=(\d+) was already resolved by the cluster`)
	reportErrRe    = regexp.MustCompile(`worker: (?:CompleteJob|FailJob) error for id=(\S+) attempt=(\d+)`)
	abandonRe      = regexp.MustCompile(`worker: abandoning job id=(\S+) attempt=(\d+)`)
	dispatchedRe   = regexp.MustCompile(`coordinator: dispatched job id=(\S+) .*attempt=(\d+)$`)
	coordFailedRe  = regexp.MustCompile(`coordinator: failed job id=(\S+) attempt=(\d+)`)
	requeuedRe     = regexp.MustCompile(`coordinator: requeued \d+ job\(s\) .*\[([^\]]*)\]$`)
	rescueFailedRe = regexp.MustCompile(`coordinator: job (\S+) PERMANENTLY_FAILED`)
)

// logTime returns a log line's timestamp, or the zero time if it has none.
func logTime(line string) time.Time {
	m := logTimeRe.FindStringSubmatch(line)
	if m == nil {
		return time.Time{}
	}
	t, err := time.ParseInLocation("2006/01/02 15:04:05", m[1], time.Local)
	if err != nil {
		return time.Time{}
	}
	return t
}

func matchLease(re *regexp.Regexp, line string) (lease, bool) {
	m := re.FindStringSubmatch(line)
	if m == nil {
		return lease{}, false
	}
	n, err := strconv.ParseInt(m[2], 10, 32)
	return lease{m[1], int32(n)}, err == nil
}

// ending is how a worker's hold on an attempt ended, by its own log.
type ending int

const (
	stillHeld    ending = iota // no line says it ended
	acknowledged               // the coordinator accepted the report
	resolved                   // the report was refused: the lease was already over
	reportError                // the worker gave up reporting
	abandoned                  // a heartbeat was refused, so the worker dropped the job
)

// holding is one attempt, as the worker that received it logged it.
type holding struct {
	lease
	w          *proc
	line       int // of the "received" line, 1-based
	reportFrom time.Time
	end        ending
	endLine    int
	endAt      time.Time
}

// readHoldings returns every attempt a worker's log shows received, in order. A
// worker runs one job at a time, so its last holding is what it had at the end.
func readHoldings(w *proc) []*holding {
	var out []*holding
	var cur *holding
	for i, l := range readLines(w.log) {
		if got, ok := matchLease(receivedRe, l); ok {
			cur = &holding{lease: got, w: w, line: i + 1}
			out = append(out, cur)
			continue
		}
		if cur == nil {
			continue
		}
		if m := reportStartRe.FindStringSubmatch(l); m != nil && m[1] == cur.job {
			cur.reportFrom = logTime(l)
			continue
		}
		for _, e := range []struct {
			re  *regexp.Regexp
			end ending
		}{{anyAckRe, acknowledged}, {resolvedRe, resolved}, {reportErrRe, reportError}, {abandonRe, abandoned}} {
			if got, ok := matchLease(e.re, l); ok && got == cur.lease {
				cur.end, cur.endLine, cur.endAt = e.end, i+1, logTime(l)
				if cur.reportFrom.IsZero() {
					cur.reportFrom = cur.endAt
				}
			}
		}
	}
	return out
}

// heldAt returns the attempt a log's first n lines show received and not
// yet ended, or nil.
func heldAt(hs []*holding, n int) *holding {
	var last *holding
	for _, x := range hs {
		if x.line <= n {
			last = x
		}
	}
	if last == nil || (last.end != stillHeld && last.endLine <= n) {
		return nil
	}
	return last
}

// requeue is one rescue of one job, as the leader that did it logged it.
type requeue struct {
	node string
	at   time.Time
	// The latest "became leader" line before it in the same log. That election
	// is when the job's 10 s deadline last restarted.
	log         string
	electedLine int
	electedAt   time.Time
}

// span is an outage with its end read from the logs.
type span struct {
	why      string
	from, to time.Time // to is zero if no leader was elected afterwards
	log      string    // where the election that ended it is logged
	line     int
}

func (s span) String() string { return "outage: " + s.why }

// evidence is everything check 5 judges from.
type evidence struct {
	received   map[lease]*holding
	killed     []killedWorker
	paused     map[lease]pause
	dispatched map[lease]time.Time
	failed     map[lease]bool       // attempts reported failed
	requeues   map[string][]requeue // by job, in time order
	outages    []span
}

// killedWorker is a worker the harness killed, and what it held at the time.
type killedWorker struct {
	w    *proc
	held *holding // nil if it held nothing
}

func (h *harness) rescueEvidence() *evidence {
	ev := &evidence{
		received: map[lease]*holding{}, paused: map[lease]pause{}, dispatched: map[lease]time.Time{},
		failed: map[lease]bool{}, requeues: map[string][]requeue{},
	}
	for _, w := range h.cl.workers {
		hs := readHoldings(w)
		for _, x := range hs {
			ev.received[x.lease] = x
		}
		if !w.killedAt.IsZero() {
			ev.killed = append(ev.killed, killedWorker{w, heldAt(hs, len(readLines(w.log)))})
		}
		for _, p := range h.sig.pauses {
			if x := heldAt(hs, p.lines); p.p == w && x != nil {
				ev.paused[x.lease] = p
			}
		}
		for _, l := range readLines(w.log) {
			if got, ok := matchLease(failAckRe, l); ok {
				ev.failed[got] = true
			}
		}
	}

	spans := make([]span, len(h.outages))
	for i, o := range h.outages {
		spans[i] = span{why: o.why, from: o.from}
	}
	for _, c := range h.cl.coords {
		electedLine, electedAt := 0, time.Time{}
		for i, l := range readLines(c.log) {
			at := logTime(l)
			if strings.Contains(l, becameLeader) {
				electedLine, electedAt = i+1, at
				for j, o := range h.outages {
					if i+1 > o.logAt[c.log] && (spans[j].to.IsZero() || at.Before(spans[j].to)) {
						spans[j].to, spans[j].log, spans[j].line = at, c.log, i+1
					}
				}
			}
			if got, ok := matchLease(dispatchedRe, l); ok {
				ev.dispatched[got] = at
			}
			if got, ok := matchLease(coordFailedRe, l); ok {
				ev.failed[got] = true
			}
			var ids []string
			if m := requeuedRe.FindStringSubmatch(l); m != nil {
				ids = strings.Fields(m[1])
			} else if m := rescueFailedRe.FindStringSubmatch(l); m != nil {
				ids = m[1:]
			}
			for _, id := range ids {
				ev.requeues[id] = append(ev.requeues[id], requeue{
					node: c.node, at: at, log: c.log, electedLine: electedLine, electedAt: electedAt})
			}
		}
	}
	ev.outages = spans
	for _, rs := range ev.requeues {
		sort.SliceStable(rs, func(i, j int) bool { return rs[i].at.Before(rs[j].at) })
	}
	return ev
}

// ── Matching rescues to causes ────────────────────────────────────────────────

// match is one cause whose evidence fits a rescue.
type match struct {
	cause  cause
	detail string
}

// rescue is one attempt taken back by the watchdog, with every cause that fits.
type rescue struct {
	lease
	matches []match
}

// rescuedAttempts returns the attempts of a terminal job that neither completed
// nor were reported failed. It goes by the final row and the reports rather
// than by "requeued" lines, because a leader can die between committing a
// requeue and logging it.
func (ev *evidence) rescuedAttempts(r row) []lease {
	var out []lease
	for a := int32(1); a <= r.Attempt; a++ {
		l := lease{r.ID, a}
		if ev.failed[l] || (r.Status == pb.JobStatus_COMPLETED && a == r.Attempt) {
			continue
		}
		out = append(out, l)
	}
	return out
}

// rescuedIn returns the rescued attempts of every terminal job in rows.
func (ev *evidence) rescuedIn(rows []row) []lease {
	var out []lease
	for _, r := range rows {
		if isTerminal(r.Status) {
			out = append(out, ev.rescuedAttempts(r)...)
		}
	}
	return out
}

// explain finds the causes that fit each rescued attempt.
func (ev *evidence) explain(leases []lease) []*rescue {
	var out, unreceived []*rescue
	for _, l := range leases {
		rs := &rescue{lease: l}
		out = append(out, rs)
		x := ev.received[l]
		if x == nil {
			if m, ok := ev.lostPoll(l); ok {
				rs.matches = append(rs.matches, m)
			}
			if _, ok := ev.dispatched[l]; ok {
				unreceived = append(unreceived, rs)
			}
			continue
		}
		for _, k := range ev.killed {
			if k.held == x {
				rs.matches = append(rs.matches, match{causeKilledHolding, k.w.String()})
			}
		}
		if p, ok := ev.paused[l]; ok {
			rs.matches = append(rs.matches, match{causePaused, p.p.String()})
		}
		if m, ok := ev.lostReport(x); ok {
			rs.matches = append(rs.matches, m)
		}
	}
	ev.matchMidPoll(unreceived)
	return out
}

// matchMidPoll ties attempts that no worker logged receiving to workers killed
// with nothing in hand, each kill to at most one attempt. Every kill's window
// is equally wide, so taking both in time order pairs off as many as possible.
func (ev *evidence) matchMidPoll(unreceived []*rescue) {
	var idle []*proc
	for _, k := range ev.killed {
		if k.held == nil {
			idle = append(idle, k.w)
		}
	}
	sort.Slice(idle, func(i, j int) bool { return idle[i].killedAt.Before(idle[j].killedAt) })
	sort.SliceStable(unreceived, func(i, j int) bool {
		return ev.dispatched[unreceived[i].lease].Before(ev.dispatched[unreceived[j].lease])
	})
	used := map[*proc]bool{}
	for _, rs := range unreceived {
		for _, w := range idle {
			if !used[w] && ev.dispatched[rs.lease].Sub(w.killedAt).Abs() <= timeSlack {
				used[w] = true
				rs.matches = append(rs.matches, match{causeKilledMidPoll, w.String()})
				break
			}
		}
	}
}

// lostPoll reports whether an attempt no worker received was dispatched into an
// outage, so the reply had nobody to deliver it.
func (ev *evidence) lostPoll(l lease) (match, bool) {
	if at, ok := ev.dispatched[l]; ok {
		for _, o := range ev.outages {
			if !at.Before(o.from.Add(-timeSlack)) && (o.to.IsZero() || !at.After(o.to)) {
				return match{causeLostPoll, o.String()}, true
			}
		}
		return match{}, false
	}
	// The leader died after committing the dispatch and before logging it. The
	// requeue then has to be timed from the election that restarted the job's
	// deadline, and that election has to be one an outage led to.
	rq, ok := ev.requeueOf(l)
	if !ok || rq.electedLine == 0 {
		return match{}, false
	}
	if wait := rq.at.Sub(rq.electedAt); wait < minOrphanWait || wait > maxOrphanWait {
		return match{}, false
	}
	for _, o := range ev.outages {
		if o.log == rq.log && o.line == rq.electedLine {
			return match{causeLostPoll, fmt.Sprintf("%s; dispatch not logged, requeued by %s %.0fs after its election",
				o, rq.node, rq.at.Sub(rq.electedAt).Seconds())}, true
		}
	}
	return match{}, false
}

// requeueOf finds the line that requeued l, an attempt with no dispatch line,
// from its place between the dispatches that were logged. If it is wrong
// because some requeue was never logged, a rescue is left without a cause, and
// the check fails.
func (ev *evidence) requeueOf(l lease) (requeue, bool) {
	var after, before time.Time
	for seen, at := range ev.dispatched {
		if seen.job != l.job {
			continue
		}
		if seen.attempt <= l.attempt && at.After(after) {
			after = at
		}
		if seen.attempt > l.attempt && (before.IsZero() || at.Before(before)) {
			before = at
		}
	}
	if !after.IsZero() {
		// A job is requeued at least 10 s after its dispatch. An earlier line, in
		// the same second as the dispatch, is the rescue that led to it.
		after = after.Add(minOrphanWait - timeSlack)
	}
	// An earlier attempt's own requeue falls after its dispatch too, so skip one
	// line per rescued attempt between that dispatch and l.
	skip := 0
	for a := l.attempt - 1; a >= 1; a-- {
		prev := lease{l.job, a}
		if !ev.failed[prev] {
			skip++
		}
		if _, ok := ev.dispatched[prev]; ok {
			break
		}
	}
	for _, rq := range ev.requeues[l.job] {
		if rq.at.Before(after) || (!before.IsZero() && rq.at.After(before)) {
			continue
		}
		if skip > 0 {
			skip--
			continue
		}
		return rq, true
	}
	return requeue{}, false
}

// lostReport reports whether the worker was trying to report the attempt during
// an outage, and failed or was told it was too late. A worker stops
// heartbeating before it reports, so the job can be rescued under it.
func (ev *evidence) lostReport(x *holding) (match, bool) {
	if x.end != reportError && x.end != resolved {
		return match{}, false
	}
	for _, o := range ev.outages {
		if !x.endAt.Before(o.from.Add(-timeSlack)) && (o.to.IsZero() || !x.reportFrom.After(o.to.Add(timeSlack))) {
			return match{causeLostReport, fmt.Sprintf("%s; %s", x.w, o)}, true
		}
	}
	return match{}, false
}

// ── The check ─────────────────────────────────────────────────────────────────

// checkRescues: the attempt arithmetic holds for every job, every rescued
// attempt matches exactly one cause, and no healthy job was lost to the cap.
func (h *harness) checkRescues(st *state) result {
	r := result{name: "every rescue is accounted for", pass: true}
	if len(st.ref) == 0 {
		r.pass = false
		r.addf("no rows to check")
		return r
	}
	ev := h.rescueEvidence()

	// Matched together, not job by job: two jobs may compete for one kill.
	byJob := map[string][]*rescue{}
	counts := map[cause]int{}
	total := 0
	for _, rs := range ev.explain(ev.rescuedIn(st.ref)) {
		byJob[rs.job] = append(byJob[rs.job], rs)
		total++
		if len(rs.matches) == 1 {
			counts[rs.matches[0].cause]++
		}
	}
	summary := fmt.Sprintf("%d rescued attempt(s)", total)
	for _, c := range allCauses {
		if counts[c] > 0 {
			summary += fmt.Sprintf("; %d %s", counts[c], c)
		}
	}
	r.addf("%s", summary)

	for _, j := range st.ref {
		if !isTerminal(j.Status) {
			// Check 1 fails the run for it; its attempts are still open.
			r.addf("note: job %s is %s, so its rescues were not examined", short(j.ID), j.Status)
			continue
		}
		ok := true
		problem := func(format string, args ...any) {
			ok = false
			r.addf("job "+short(j.ID)+": "+format, args...)
		}

		want, formula := j.RetryCount+j.Rescues, "retries + rescues"
		if j.Status == pb.JobStatus_COMPLETED {
			want, formula = want+1, formula+" + 1"
		}
		if j.Attempt != want {
			problem("%s on attempt %d, but %s = %d", j.Status, j.Attempt, formula, want)
		}
		if n := len(byJob[j.ID]); n != int(j.Rescues) {
			problem("%d attempt(s) neither completed nor were reported failed, but the row counts %d rescue(s)", n, j.Rescues)
		}

		harnessOnly := true
		for _, rs := range byJob[j.ID] {
			switch len(rs.matches) {
			case 0:
				harnessOnly = false
				problem("attempt %d was rescued with no known cause", rs.attempt)
			case 1:
				m := rs.matches[0]
				harnessOnly = harnessOnly && m.cause.byHarness()
				r.addf("job %s: %s (%s)", rs.lease, m.cause, m.detail)
			default:
				harnessOnly = false
				var names []string
				for _, m := range rs.matches {
					names = append(names, fmt.Sprintf("%s (%s)", m.cause, m.detail))
				}
				problem("attempt %d fits %d causes, want exactly one: %s", rs.attempt, len(rs.matches), strings.Join(names, "; "))
			}
		}
		if j.Status == pb.JobStatus_PERMANENTLY_FAILED && j.Rescues >= queue.MaxRescues {
			if ok && harnessOnly {
				r.addf("job %s: capped by the harness: kills or pauses explain all %d rescues", short(j.ID), j.Rescues)
			} else {
				problem("lost to the rescue cap, and kills or pauses do not explain all %d rescues", j.Rescues)
			}
		}
		if !ok {
			r.pass = false
			r.addf("  every log line for job %s:", j.ID)
			for _, l := range h.jobLogLines(j.ID) {
				r.addf("  %s", l)
			}
		}
	}
	return r
}
