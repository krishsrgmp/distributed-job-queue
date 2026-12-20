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
	live      []*proc          // live coordinators
	snaps     map[string][]row // node -> rows; only nodes that could be read
	snapErrs  map[string]error
	ref       []row // the first readable live node's rows: the status reference
	refNode   string
	records   []effects.Record
	recordErr error
	acks      []ack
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
	for _, w := range h.cl.workers {
		for i, l := range readLines(w.log) {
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

// check gathers the settled state, prints a per-job table, and runs the four
// invariant checks.
func (h *harness) check() []result {
	st := h.gather()
	h.reportWorkerPause()
	h.reportLeaderPause()
	h.printJobTable(st)
	return []result{
		h.checkTerminal(st),
		h.checkAcks(st),
		h.checkEffects(st),
		h.checkConsistent(st),
	}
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

func (h *harness) printJobTable(st *state) {
	status := map[string]row{}
	for _, r := range st.ref {
		status[r.ID] = r
	}
	acksBy := map[string][]string{}
	for _, a := range st.acks {
		acksBy[a.jobID] = append(acksBy[a.jobID], fmt.Sprintf("%s@a%d", h.workerLabel(a.worker), a.attempt))
	}
	succBy, failBy := map[string][]string{}, map[string]int{}
	for _, r := range st.records {
		if r.Outcome == effects.OutcomeSuccess {
			succBy[r.JobID] = append(succBy[r.JobID], fmt.Sprintf("%s(retry=%d)", h.labelForID(r.WorkerID), r.RetryCount))
		} else {
			failBy[r.JobID]++
		}
	}

	fmt.Println()
	fmt.Printf("Jobs (status from %s):\n", st.refNode)
	fmt.Printf("  %-8s  %-18s  %-5s  %-7s  %-30s  %s\n", "job", "status", "retry", "attempt", "completion acked to", "success records (failure records)")
	for _, id := range h.submitted {
		r, ok := status[id]
		s, retry, attempt := "MISSING", "-", "-"
		if ok {
			s, retry, attempt = r.Status.String(), fmt.Sprint(r.RetryCount), fmt.Sprint(r.Attempt)
		}
		recs := strings.Join(succBy[id], ", ")
		if recs == "" {
			recs = "none"
		}
		if n := failBy[id]; n > 0 {
			recs += fmt.Sprintf(" (%d)", n)
		}
		acked := strings.Join(acksBy[id], ", ")
		if acked == "" {
			acked = "none"
		}
		fmt.Printf("  %-8s  %-18s  %-5s  %-7s  %-30s  %s\n", short(id), s, retry, attempt, acked, recs)
	}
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

// checkEffects: each COMPLETED job has exactly one success record, and no job
// that is not COMPLETED has any.
func (h *harness) checkEffects(st *state) result {
	r := result{name: "exactly one successful side effect per completed job", pass: true}
	if st.recordErr != nil {
		r.pass = false
		r.addf("cannot read side-effect records: %v", st.recordErr)
		return r
	}

	succ := map[string][]effects.Record{}
	nFail := 0
	for _, rec := range st.records {
		if rec.Outcome == effects.OutcomeSuccess {
			succ[rec.JobID] = append(succ[rec.JobID], rec)
		} else {
			nFail++
		}
	}
	r.addf("%d records: %d success, %d failure", len(st.records), len(st.records)-nFail, nFail)

	submitted := map[string]bool{}
	for _, id := range h.submitted {
		submitted[id] = true
	}
	status := map[string]pb.JobStatus{}
	for _, row := range st.ref {
		status[row.ID] = row.Status
	}

	completed, exactlyOne := 0, 0
	for _, id := range h.submitted {
		recs := succ[id]
		isCompleted := status[id] == pb.JobStatus_COMPLETED
		if isCompleted {
			completed++
		}
		switch {
		case isCompleted && len(recs) == 1:
			exactlyOne++
		case isCompleted:
			r.pass = false
			r.addf("job %s is COMPLETED with %d success records:", id, len(recs))
		case len(recs) > 0:
			r.pass = false
			r.addf("job %s is %s but has %d success records:", id, status[id], len(recs))
		}
		if len(recs) != 1 || !isCompleted {
			for _, rec := range recs {
				r.addf("  %s  %s execution=%s retry_count=%d", h.at(rec.AtUnixNano),
					h.labelForID(rec.WorkerID), rec.ExecutionID, rec.RetryCount)
			}
		}
	}
	r.addf("%d of %d COMPLETED jobs have exactly one success record", exactlyOne, completed)

	var strays []string
	for id := range succ {
		if !submitted[id] {
			strays = append(strays, id)
		}
	}
	sort.Strings(strays)
	for _, id := range strays {
		r.pass = false
		r.addf("success record for a job this run did not submit: %s", id)
	}
	return r
}

// checkConsistent: every live node's jobs table holds the same rows, compared
// sorted by job id.
func (h *harness) checkConsistent(st *state) result {
	r := result{name: "live nodes' databases hold identical rows", pass: true}
	if len(st.live) < 2 {
		r.pass = false
		r.addf("only %d live node(s); nothing to compare", len(st.live))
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
	for i, r := range results {
		verdict := "PASS"
		if !r.pass {
			verdict, pass = "FAIL", false
		}
		fmt.Printf("  %s  %d. %s\n", verdict, i+1, r.name)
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
