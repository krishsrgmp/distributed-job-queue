package main

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"strings"
	"time"

	"job-queue/internal/queue"
	pb "job-queue/proto"
)

// The worker-kill scenario SIGKILLs a random worker every so often and starts a
// replacement in its place, until every job is terminal. A killed worker's job
// has to be rescued by the watchdog and finished by someone else.

// killSchedule draws the kills from a seed: when each falls, counted from the
// start of the scenario, and which slot it hits. The seed fixes only these. Work
// durations, ids and who gets which job still vary from run to run.
type killSchedule struct {
	rng   *rand.Rand
	every time.Duration
	slots int
	at    time.Duration // of the latest kill drawn
}

func newKillSchedule(seed int64, every time.Duration, slots int) *killSchedule {
	return &killSchedule{rng: rand.New(rand.NewSource(seed)), every: every, slots: slots}
}

// next draws the next kill, a random 0.5 to 1.5 times the interval after the
// one before it.
func (s *killSchedule) next() (at time.Duration, slot int) {
	s.at += time.Duration((0.5 + s.rng.Float64()) * float64(s.every))
	return s.at, s.rng.Intn(s.slots)
}

// workerKill records what the worker-kill scenario did, for the report.
type workerKill struct {
	slots []*proc // the worker now in each slot
	kills []slotKill
}

// slotKill is one kill and the replacement started after it.
type slotKill struct {
	slot        int
	victim      *proc
	held        *holding // what the victim's log shows it held, or nil
	replacement *proc
}

func (h *harness) runWorkerKill(ctx context.Context) error {
	wk := &workerKill{slots: append([]*proc{}, h.cl.workers...)}
	h.wk = wk
	sched := newKillSchedule(h.opt.seed, h.opt.killEvery, len(wk.slots))
	h.logf("worker-kill: seed=%d, a kill every %s on average across %d slots",
		h.opt.seed, h.opt.killEvery, len(wk.slots))

	begin := time.Now()
	deadline := h.submittedAt.Add(h.opt.deadline)
	for {
		after, slot := sched.next()
		until := begin.Add(after)
		if until.After(deadline) {
			until = deadline
		}
		done, err := waitFor(ctx, h.opt.poll, time.Until(until), h.jobsTerminal)
		if err != nil {
			return err
		}
		if done {
			break
		}
		if !time.Now().Before(deadline) {
			h.logf("worker-kill: deadline reached with jobs still open; no more kills")
			break // check 1 fails the run
		}

		victim := wk.slots[slot]
		if _, err := h.kill(victim); err != nil {
			return fmt.Errorf("worker-kill: %w", err)
		}
		// The victim is gone, so its log is complete.
		k := slotKill{slot: slot, victim: victim, held: heldAt(readHoldings(victim), len(readLines(victim.log)))}
		if k.replacement, err = h.startWorker(ctx); err != nil {
			return fmt.Errorf("worker-kill: replace %s: %w", victim, err)
		}
		wk.slots[slot] = k.replacement
		wk.kills = append(wk.kills, k)
		h.logf("worker-kill: kill %d, slot %d: %s was holding %s; replaced by %s", len(wk.kills), slot+1,
			h.workerLabel(victim), k.heldString(), h.workerLabel(k.replacement))
	}

	if len(wk.kills) == 0 {
		// The checks would pass on a run that tested nothing.
		return errors.New("worker-kill: the run ended before the first kill; use more --jobs or a shorter --kill-every")
	}
	h.logf("worker-kill: %d workers killed and replaced", len(wk.kills))
	return nil
}

func (k slotKill) heldString() string {
	if k.held == nil {
		return "nothing"
	}
	return k.held.lease.String()
}

// reportWorkerKill prints the kills and what became of the work they hit.
func (h *harness) reportWorkerKill(st *state) {
	if h.wk == nil {
		return
	}
	fmt.Println()
	for _, l := range h.workerKillReport(st) {
		fmt.Println(l)
	}
}

func (h *harness) workerKillReport(st *state) []string {
	out := []string{fmt.Sprintf("Scenario evidence (worker-kill), seed=%d, a kill every %s on average:", h.opt.seed, h.opt.killEvery)}
	addf := func(format string, args ...any) { out = append(out, "  "+fmt.Sprintf(format, args...)) }

	ev := h.rescueEvidence()
	rescues := ev.explain(ev.rescuedIn(st.ref))
	rescued := map[lease]bool{}
	midPoll := map[string]lease{} // killed worker -> the dispatch it never logged
	for _, rs := range rescues {
		rescued[rs.lease] = true
		if len(rs.matches) == 1 && rs.matches[0].cause == causeKilledMidPoll {
			midPoll[rs.matches[0].detail] = rs.lease
		}
	}
	final := map[string]row{}
	for _, r := range st.ref {
		final[r.ID] = r
	}

	busy := 0
	for i, k := range h.wk.kills {
		var what string
		if k.held != nil {
			busy++
			what = "holding " + k.heldString()
			switch r := final[k.held.job]; {
			case rescued[k.held.lease]:
				what += ", which was rescued"
			case r.Status == pb.JobStatus_COMPLETED && r.Attempt == k.held.attempt:
				what += ", whose completion had already been accepted"
			default:
				what += ", with no rescue found"
			}
		} else if l, ok := midPoll[k.victim.String()]; ok {
			what = "mid-poll: dispatched " + l.String() + ", never received, rescued"
		} else {
			what = "holding nothing"
		}
		addf("%s  kill %d, slot %d: %s pid=%d %s", h.at(k.victim.killedAt.UnixNano()), i+1, k.slot+1,
			h.workerLabel(k.victim), k.victim.pid, what)
	}

	addf("kills: %d (%d of a worker holding a job, %d of one holding nothing)", len(h.wk.kills), busy, len(h.wk.kills)-busy)
	addf("%s", tallyRescues(rescues))
	rr := countReruns(st)
	addf("jobs dispatched more than once: %d", rr.redispatched)
	addf("jobs whose work finished more than once: %d", rr.refinished)
	if len(rr.capped) == 0 {
		addf("jobs that hit the rescue cap: 0")
	} else {
		addf("jobs that hit the rescue cap: %d (%s); check 5 says whether kills explain them", len(rr.capped), strings.Join(rr.capped, ", "))
	}
	return out
}

// tallyRescues counts rescues by cause, on one line.
func tallyRescues(rescues []*rescue) string {
	counts := map[cause]int{}
	unclear := 0
	for _, rs := range rescues {
		if len(rs.matches) == 1 {
			counts[rs.matches[0].cause]++
		} else {
			unclear++
		}
	}
	out := fmt.Sprintf("rescues: %d", len(rescues))
	for _, c := range allCauses {
		if counts[c] > 0 {
			out += fmt.Sprintf("; %d %s", counts[c], c)
		}
	}
	if unclear > 0 {
		out += fmt.Sprintf("; %d without exactly one cause (see check 5)", unclear)
	}
	return out
}

// reruns counts the jobs that did not go through in one clean run. Dispatched
// twice and finished twice are different: a killed worker's work may never have
// finished.
type reruns struct {
	redispatched, refinished int
	capped                   []string // short ids of jobs that hit the rescue cap
}

func countReruns(st *state) reruns {
	var rr reruns
	for _, r := range st.ref {
		if r.Attempt > 1 {
			rr.redispatched++
		}
		if r.Status == pb.JobStatus_PERMANENTLY_FAILED && r.Rescues >= queue.MaxRescues {
			rr.capped = append(rr.capped, short(r.ID))
		}
	}
	runs := map[string]int{}
	for _, rec := range st.records {
		if runs[rec.JobID]++; runs[rec.JobID] == 2 {
			rr.refinished++
		}
	}
	return rr
}
