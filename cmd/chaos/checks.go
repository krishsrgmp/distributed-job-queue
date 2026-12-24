package main

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"job-queue/internal/effects"
	pb "job-queue/proto"
)

// result is one invariant's verdict and the evidence behind it.
type result struct {
	name     string
	pass     bool
	evidence []string
	extra    bool // not one of the numbered checks
}

func (r *result) addf(format string, args ...any) {
	r.evidence = append(r.evidence, fmt.Sprintf(format, args...))
}

// ack is one "coordinator acknowledged completion" line in a worker log.
type ack struct {
	jobID   string
	attempt int32 // the attempt the worker reported; 0 if the line carries none
	worker  *proc
	line    int // 1-based line number in the worker's log
}

// state is everything the checks read, gathered once after settle.
type state struct {
	live       []*proc          // live coordinators
	snaps      map[string][]row // node -> rows; only nodes that could be read
	snapErrs   map[string]error
	ref        []row // the first readable live node's rows: the status reference
	refNode    string
	records    []effects.Record // per-execution records: one per run
	recordErr  error
	applied    []effects.Applied // the applied-effect store: at most one per job
	appliedErr error
	// execAttempt maps an execution id to the attempt it ran under, read from
	// the worker logs, since the execution record itself carries no attempt.
	execAttempt map[string]int32
	acks        []ack
}

func (h *harness) gather() *state {
	st := &state{snaps: map[string][]row{}, snapErrs: map[string]error{}}
	st.live = h.liveCoords()
	for _, p := range st.live {
		rows, err := snapshot(dbPath(h.root, p.node))
		if err != nil {
			st.snapErrs[p.node] = err
			continue
		}
		st.snaps[p.node] = rows
		if st.ref == nil {
			st.ref, st.refNode = rows, p.node
		}
	}
	st.records, st.recordErr = effects.ReadDir(h.root + "/data/effects")
	st.applied, st.appliedErr = effects.ReadApplied(h.root + "/data/effects")
	st.execAttempt = map[string]int32{}
	for _, w := range h.cl.workers {
		running := map[string]int32{} // job id -> attempt of this worker's latest execution
		for i, l := range readLines(w.log) {
			if m := executeRe.FindStringSubmatch(l); m != nil {
				n, _ := strconv.ParseInt(m[2], 10, 32)
				running[m[1]] = int32(n)
			}
			if m := recordRe.FindStringSubmatch(l); m != nil {
				st.execAttempt[m[2]] = running[m[1]]
			}
			if m := ackRe.FindStringSubmatch(l); m != nil {
				a := ack{jobID: m[1], worker: w, line: i + 1}
				if n, err := strconv.ParseInt(m[2], 10, 32); err == nil {
					a.attempt = int32(n)
				}
				st.acks = append(st.acks, a)
			}
		}
	}
	return st
}

// check gathers the settled state, prints a per-job table, and runs the five
// invariant checks, then the check that nothing died on its own and any the
// scenario adds.
func (h *harness) check() []result {
	st := h.gather()
	h.reportWorkerPause()
	h.reportLeaderPause()
	h.reportPoison(st)
	h.reportWorkerKill(st)
	h.reportLeaderKills(st)
	h.reportFollowerKill()
	h.reportQuorumLoss(st)
	h.reportFailoverTime(st)
	h.printJobTable(st)
	results := []result{
		h.checkTerminal(st),
		h.checkAcks(st),
		h.checkEffects(st),
		h.checkConsistent(st),
		h.checkRescues(st),
		h.checkExits(),
	}
	if h.lp != nil {
		results = append(results, h.checkLeaderPause())
	}
	if h.lk != nil {
		results = append(results, h.checkLeaderKills())
	}
	if h.fk != nil {
		results = append(results, h.checkFollowerKill()...)
	}
	if h.ql != nil {
		results = append(results, h.checkQuorumLoss(st)...)
	}
	if h.ft != nil {
		results = append(results, h.checkFailoverTime())
	}
	return results
}

// checkExits: no process died unless the harness killed it. A crash is a bug
// even when the cluster recovers from it well enough to pass the other checks.
func (h *harness) checkExits() result {
	r := result{name: "no process died unless the harness killed it", pass: true, extra: true}
	for _, l := range h.unexpectedExits() {
		r.pass = false
		r.addf("%s", l)
	}
	return r
}

// workerLabel names a worker by log file and id, e.g. "worker-2[ba608b5e]".
func (h *harness) workerLabel(w *proc) string {
	return fmt.Sprintf("%s[%s]", w.role, h.workerIDs[w])
}

// labelForID maps a worker id from a side-effect record back to its log.
func (h *harness) labelForID(id string) string {
	for w, wid := range h.workerIDs {
		if wid == id {
			return h.workerLabel(w)
		}
	}
	return "unknown[" + id + "]"
}

func short(id string) string {
	if len(id) > 8 {
		return id[:8]
	}
	return id
}

func (h *harness) at(unixNano int64) string {
	return fmt.Sprintf("+%.1fs", time.Unix(0, unixNano).Sub(h.start).Seconds())
}

// maxFullTable is the largest run whose job table prints every row. Above it
// only the unusual ones are worth reading.
const maxFullTable = 50

// unusual reports whether a job did anything but complete on its first attempt
// with one ack, one effect and one execution.
func unusual(r row, acks, effects, execs int) bool {
	return r.Status != pb.JobStatus_COMPLETED || r.Attempt > 1 || r.RetryCount > 0 || r.Rescues > 0 ||
		acks != 1 || effects != 1 || execs != 1
}

func (h *harness) printJobTable(st *state) {
	fmt.Println()
	for _, l := range h.jobTable(st) {
		fmt.Println(l)
	}
}

func (h *harness) jobTable(st *state) []string {
	status := map[string]row{}
	for _, r := range st.ref {
		status[r.ID] = r
	}
	acksBy := map[string][]string{}
	for _, a := range st.acks {
		acksBy[a.jobID] = append(acksBy[a.jobID], fmt.Sprintf("%s@a%d", h.workerLabel(a.worker), a.attempt))
	}
	execsBy := map[string][]string{}
	for _, r := range st.records {
		label := h.execLabel(st, r.WorkerID, r.ExecutionID)
		if r.Outcome != effects.OutcomeSuccess {
			label += "(" + r.Outcome + ")"
		}
		execsBy[r.JobID] = append(execsBy[r.JobID], label)
	}
	appliedBy := map[string][]string{}
	for _, a := range st.applied {
		appliedBy[a.JobID] = append(appliedBy[a.JobID], fmt.Sprintf("%s@a%d", h.labelForID(a.WorkerID), a.Attempt))
	}
	orNone := func(xs []string) string {
		if len(xs) == 0 {
			return "none"
		}
		return strings.Join(xs, ", ")
	}

	out := []string{
		fmt.Sprintf("Jobs (status from %s):", st.refNode),
		fmt.Sprintf("  %-8s  %-18s  %-5s  %-7s  %-7s  %-24s  %-24s  %s",
			"job", "status", "retry", "rescues", "attempt", "completion acked to", "effect applied by", "executions"),
	}
	omitted := 0
	for _, id := range h.submitted {
		r, ok := status[id]
		if len(h.submitted) > maxFullTable && ok && !unusual(r, len(acksBy[id]), len(appliedBy[id]), len(execsBy[id])) {
			omitted++
			continue
		}
		s, retry, rescues, attempt := "MISSING", "-", "-", "-"
		if ok {
			s, retry, rescues, attempt = r.Status.String(), fmt.Sprint(r.RetryCount), fmt.Sprint(r.Rescues), fmt.Sprint(r.Attempt)
		}
		out = append(out, fmt.Sprintf("  %-8s  %-18s  %-5s  %-7s  %-7s  %-24s  %-24s  %s", short(id), s, retry, rescues, attempt,
			orNone(acksBy[id]), orNone(appliedBy[id]), orNone(execsBy[id])))
	}
	if omitted > 0 {
		out = append(out, fmt.Sprintf("  (%d of %d jobs omitted: each COMPLETED on attempt 1 with one ack, one effect and one execution)",
			omitted, len(h.submitted)))
	}
	return out
}

// execLabel names an execution by worker and attempt, e.g. "worker-1[606b4af3]@a1".
func (h *harness) execLabel(st *state, workerID, executionID string) string {
	if a, ok := st.execAttempt[executionID]; ok {
		return fmt.Sprintf("%s@a%d", h.labelForID(workerID), a)
	}
	return h.labelForID(workerID) + "@a?"
}

// checkTerminal: every submitted job is COMPLETED or PERMANENTLY_FAILED on
// every live node, and that happened within the deadline.
func (h *harness) checkTerminal(st *state) result {
	r := result{name: "every job ends COMPLETED or PERMANENTLY_FAILED", pass: true}
	if h.terminalOK {
		r.addf("all %d jobs terminal on at least one node %.1fs after submission (deadline %s)",
			len(h.submitted), h.terminalAfter.Seconds(), h.opt.deadline)
	} else {
		r.pass = false
		r.addf("deadline %s passed before every job was terminal", h.opt.deadline)
	}
	if len(st.snaps) == 0 {
		r.pass = false
		r.addf("no live node's database could be read")
	}

	submitted := map[string]bool{}
	for _, id := range h.submitted {
		submitted[id] = true
	}
	for _, p := range st.live {
		if err, bad := st.snapErrs[p.node]; bad {
			r.pass = false
			r.addf("%s: cannot read database: %v", p.node, err)
			continue
		}
		rows := st.snaps[p.node]
		counts := map[pb.JobStatus]int{}
		seen := map[string]bool{}
		var bad []string
		for _, row := range rows {
			counts[row.Status]++
			seen[row.ID] = true
			if !submitted[row.ID] {
				bad = append(bad, "unexpected job (not submitted by this run): "+row.String())
			} else if !isTerminal(row.Status) {
				bad = append(bad, "not terminal: "+row.String())
			}
		}
		for _, id := range h.submitted {
			if !seen[id] {
				bad = append(bad, "missing submitted job "+id)
			}
		}
		r.addf("%s: %s", p.node, formatCounts(counts))
		for _, b := range bad {
			r.pass = false
			r.addf("  %s: %s", p.node, b)
		}
	}
	// Not a failure: why each job that failed permanently did so.
	for _, row := range st.ref {
		if row.Status == pb.JobStatus_PERMANENTLY_FAILED {
			r.addf("job %s is PERMANENTLY_FAILED (retries=%d rescues=%d): %s", short(row.ID), row.RetryCount, row.Rescues, row.Reason)
		}
	}
	return r
}

func formatCounts(counts map[pb.JobStatus]int) string {
	var parts []string
	for s := pb.JobStatus_PENDING; s <= pb.JobStatus_PERMANENTLY_FAILED; s++ {
		if counts[s] > 0 {
			parts = append(parts, fmt.Sprintf("%d %s", counts[s], s))
		}
	}
	if len(parts) == 0 {
		return "no rows"
	}
	return strings.Join(parts, ", ")
}

// checkAcks: at most one "coordinator acknowledged completion" per job across
// all worker logs, and that acknowledgment went to the job's final attempt as
// recorded in the database. Before fencing, a reclaimed worker could report
// first and be credited for a job another worker was running; this is the
// check that catches it. Which worker got each acknowledgment is in the job
// table.
func (h *harness) checkAcks(st *state) result {
	r := result{name: "at most one accepted completion per job, from its final attempt", pass: true}
	byJob := map[string][]ack{}
	perWorker := map[*proc]int{}
	for _, a := range st.acks {
		byJob[a.jobID] = append(byJob[a.jobID], a)
		perWorker[a.worker]++
	}

	var tally []string
	for _, w := range h.cl.workers {
		tally = append(tally, fmt.Sprintf("%s=%d", h.workerLabel(w), perWorker[w]))
	}
	r.addf("%d acknowledgments for %d distinct jobs; by worker: %s", len(st.acks), len(byJob), strings.Join(tally, " "))

	status := map[string]pb.JobStatus{}
	final := map[string]int32{}
	for _, row := range st.ref {
		status[row.ID] = row.Status
		final[row.ID] = row.Attempt
	}
	for _, id := range h.submitted {
		acks := byJob[id]
		for _, a := range acks {
			if a.attempt != final[id] {
				r.pass = false
				r.addf("job %s acknowledged to %s on attempt %d, but its final attempt is %d (%s line %d)",
					id, h.workerLabel(a.worker), a.attempt, final[id], h.rel(a.worker.log), a.line)
			}
		}
		if len(acks) > 1 {
			r.pass = false
			var who []string
			for _, a := range acks {
				who = append(who, fmt.Sprintf("%s (%s line %d)", h.workerLabel(a.worker), h.rel(a.worker.log), a.line))
			}
			r.addf("job %s acknowledged %d times: %s", id, len(acks), strings.Join(who, "; "))
		}
		if len(acks) == 0 && status[id] == pb.JobStatus_COMPLETED {
			// Not a violation: the ack can be lost even though the commit
			// happened. Shown so a missing ack never goes unnoticed.
			r.addf("note: job %s is COMPLETED but no worker logged an acknowledgment", short(id))
		}
	}
	return r
}

// checkEffects: each COMPLETED job has exactly one applied effect in the
// shared store, and every applied effect belongs to a job this run submitted
// and to an execution that recorded itself.
//
// Executions and applied effects are reported separately, on purpose. The
// work can run more than once (a reclaimed worker finishes late), and the
// per-execution records show every run. What must not repeat is the effect:
// "ran twice, applied once" passes. A job that ended PERMANENTLY_FAILED may
// still have applied its effect (a run applied it and then lost its lease);
// that is reported, not failed, because the guarantee does not exclude it.
func (h *harness) checkEffects(st *state) result {
	r := result{name: "exactly one applied effect per completed job", pass: true}
	if st.recordErr != nil {
		r.pass = false
		r.addf("cannot read execution records: %v", st.recordErr)
		return r
	}
	if st.appliedErr != nil {
		r.pass = false
		r.addf("cannot read the applied-effect store: %v", st.appliedErr)
		return r
	}

	execs := map[string][]effects.Record{}
	recorded := map[string]bool{}
	nFail := 0
	for _, rec := range st.records {
		execs[rec.JobID] = append(execs[rec.JobID], rec)
		recorded[rec.ExecutionID] = true
		if rec.Outcome != effects.OutcomeSuccess {
			nFail++
		}
	}
	applied := map[string][]effects.Applied{}
	for _, a := range st.applied {
		applied[a.JobID] = append(applied[a.JobID], a)
	}
	r.addf("%d executions recorded (%d success, %d failure); %d effects applied",
		len(st.records), len(st.records)-nFail, nFail, len(st.applied))

	submitted := map[string]bool{}
	for _, id := range h.submitted {
		submitted[id] = true
	}
	status := map[string]pb.JobStatus{}
	for _, row := range st.ref {
		status[row.ID] = row.Status
	}

	completed, exactlyOne, reran := 0, 0, 0
	for _, id := range h.submitted {
		apps := applied[id]
		isCompleted := status[id] == pb.JobStatus_COMPLETED
		if isCompleted {
			completed++
		}
		switch {
		case isCompleted && len(apps) == 1:
			exactlyOne++
		case isCompleted:
			r.pass = false
			r.addf("job %s is COMPLETED with %d applied effects", id, len(apps))
		case len(apps) > 1:
			r.pass = false
			r.addf("job %s is %s with %d applied effects", id, status[id], len(apps))
		case len(apps) == 1:
			r.addf("note: job %s is %s but its effect was applied by %s; "+
				"a job that did not complete may still have applied its effect",
				short(id), status[id], h.execLabel(st, apps[0].WorkerID, apps[0].ExecutionID))
		}
		for _, a := range apps {
			if !recorded[a.ExecutionID] {
				r.pass = false
				r.addf("job %s: effect applied by execution %s, which has no execution record", id, a.ExecutionID)
			}
		}

		if len(execs[id]) > 1 {
			reran++
			r.addf("job %s ran %d times, %s:", id, len(execs[id]), timesApplied(len(apps)))
			for _, rec := range execs[id] {
				var verdict string
				switch {
				case rec.Outcome != effects.OutcomeSuccess:
					verdict = rec.Outcome + ", no effect"
				case len(apps) > 0 && rec.ExecutionID == apps[0].ExecutionID:
					verdict = "effect APPLIED"
				default:
					verdict = h.whyNotApplied(rec, apps)
				}
				r.addf("  %s  %s execution=%s  %s", h.at(rec.AtUnixNano),
					h.execLabel(st, rec.WorkerID, rec.ExecutionID), rec.ExecutionID, verdict)
			}
		}
	}
	r.addf("%d of %d COMPLETED jobs have exactly one applied effect; %d job(s) ran more than once",
		exactlyOne, completed, reran)

	var strays []string
	for id := range applied {
		if !submitted[id] {
			strays = append(strays, id)
		}
	}
	sort.Strings(strays)
	for _, id := range strays {
		r.pass = false
		r.addf("applied effect for a job this run did not submit: %s", id)
	}
	return r
}

// Labels for a successful execution whose effect is not the applied one.
const (
	labelAlreadyApplied = "effect not applied (already applied)"
	labelStoreError     = "effect not applied (the worker logged an effect store error)"
	labelKilledBefore   = "effect not applied (worker killed before applying it)"
	labelUnexplained    = "effect not applied (the worker's log does not show why)"
)

// whyNotApplied labels a successful execution whose effect is not in the store.
// It only describes: the check's verdict never depends on it.
//
// The worker's own log decides. If it has no line about the effect, the worker
// may have been killed first, but only a kill before the winning effect was
// applied proves that. After a later kill, the worker may have found the effect
// already there and died before logging so.
func (h *harness) whyNotApplied(rec effects.Record, apps []effects.Applied) string {
	var w *proc
	for p, id := range h.workerIDs {
		if id == rec.WorkerID {
			w = p
		}
	}
	if w == nil {
		return labelUnexplained
	}

	recorded, movedOn := false, false
	for _, l := range readLines(w.log) {
		if !recorded {
			m := recordRe.FindStringSubmatch(l)
			recorded = m != nil && m[2] == rec.ExecutionID
			continue
		}
		if receivedRe.MatchString(l) {
			movedOn = true // the lines from here on are about another execution
			break
		}
		if m := alreadyAppliedRe.FindStringSubmatch(l); m != nil && m[1] == rec.JobID {
			return labelAlreadyApplied
		}
		if m := applyErrorRe.FindStringSubmatch(l); m != nil && m[1] == rec.JobID {
			return labelStoreError
		}
	}

	// A worker logs the record right after writing it. So a record with no log
	// line is also from a worker that died there.
	appliedLater := len(apps) == 0 || apps[0].AtUnixNano > w.killedAt.UnixNano()
	if !movedOn && !w.killedAt.IsZero() && appliedLater {
		return labelKilledBefore
	}
	return labelUnexplained
}

func timesApplied(n int) string {
	switch n {
	case 0:
		return "never applied"
	case 1:
		return "applied once"
	default:
		return fmt.Sprintf("applied %d times", n)
	}
}

// checkConsistent: all three nodes are live, and their jobs tables hold the
// same rows, compared sorted by job id. A scenario restarts whatever it kills,
// so a node missing at the end is a failure, not a smaller comparison.
func (h *harness) checkConsistent(st *state) result {
	r := result{name: "all three nodes are live and their databases hold identical rows", pass: true}
	if len(st.live) != len(nodeIDs) {
		r.pass = false
		var names []string
		for _, p := range st.live {
			names = append(names, p.node)
		}
		r.addf("%d of %d nodes live: %s", len(st.live), len(nodeIDs), strings.Join(names, ", "))
	}
	for _, p := range st.live {
		if err, bad := st.snapErrs[p.node]; bad {
			r.pass = false
			r.addf("%s: cannot read database: %v", p.node, err)
			continue
		}
		rows := st.snaps[p.node]
		r.addf("%s: %d rows, sha256 %s", p.node, len(rows), hashRows(rows))
		if p.node == st.refNode {
			continue
		}
		if diff := diffRows(st.ref, rows); len(diff) > 0 {
			r.pass = false
			r.addf("  %s differs from %s:", p.node, st.refNode)
			for _, d := range diff {
				r.addf("    %s", d)
			}
		}
	}
	return r
}

func hashRows(rows []row) string {
	sum := sha256.New()
	for _, r := range rows {
		fmt.Fprintln(sum, r.String())
	}
	return hex.EncodeToString(sum.Sum(nil))[:16]
}

// diffRows lists the rows that differ between two id-sorted tables.
func diffRows(a, b []row) []string {
	am, bm := map[string]row{}, map[string]row{}
	ids := map[string]bool{}
	for _, r := range a {
		am[r.ID], ids[r.ID] = r, true
	}
	for _, r := range b {
		bm[r.ID], ids[r.ID] = r, true
	}
	sorted := make([]string, 0, len(ids))
	for id := range ids {
		sorted = append(sorted, id)
	}
	sort.Strings(sorted)

	var out []string
	for _, id := range sorted {
		ra, inA := am[id]
		rb, inB := bm[id]
		switch {
		case !inA:
			out = append(out, "only in other: "+rb.String())
		case !inB:
			out = append(out, "only in reference: "+ra.String())
		case !equalRows([]row{ra}, []row{rb}):
			out = append(out, "reference: "+ra.String(), "other:     "+rb.String())
		}
	}
	return out
}

// report prints the verdicts and returns the exit code.
func (h *harness) report(results []result) int {
	fmt.Println()
	fmt.Printf("Checks (scenario=%s):\n", h.opt.scenario)
	pass := true
	n := 0
	for _, r := range results {
		verdict := "PASS"
		if !r.pass {
			verdict, pass = "FAIL", false
		}
		label := "-"
		if !r.extra {
			n++
			label = fmt.Sprintf("%d.", n)
		}
		fmt.Printf("  %s  %s %s\n", verdict, label, r.name)
		for _, e := range r.evidence {
			fmt.Printf("          %s\n", e)
		}
	}
	if !h.workersIdle {
		fmt.Println("  WARNING: not every worker was idle when the checks ran")
	}
	fmt.Println()
	if pass {
		fmt.Println("RESULT: PASS")
		return exitPass
	}
	fmt.Println("RESULT: FAIL")
	return exitFail
}
