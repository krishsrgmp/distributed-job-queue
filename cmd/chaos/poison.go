package main

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"syscall"
	"time"

	"job-queue/internal/queue"
)

// The poison scenario stands in for a job that kills every worker that runs it.
// Each worker that starts the chosen job P is SIGSTOPped mid-job and held, so
// to the coordinator it has died: no heartbeats, and the watchdog rescues the
// job. After queue.MaxRescues rescues the coordinator marks P
// PERMANENTLY_FAILED instead of dispatching it again.
//
// Then every held worker is resumed. Each one's work time ran out while it was
// stopped, so each finishes P: records its execution, applies P's effect
// (the first to get there wins), and reports, and every report is refused
// because P is no longer RUNNING. That shows the cap working live, and also
// guarantee limit (b): a PERMANENTLY_FAILED job may still have applied its
// effect.
const (
	poisonDefaultDeadline = 5 * time.Minute
	// poisonTimeout bounds the whole fault: MaxRescues rounds of a ~15 s
	// reclaim plus however long P waits behind other jobs each time.
	poisonTimeout = 4 * time.Minute
)

// poisonPause is one dispatch of P, caught and stopped mid-job.
type poisonPause struct {
	worker  *proc
	attempt int
	at      time.Duration
}

// poisonRun records what the poison scenario did, for the report.
type poisonRun struct {
	job      string
	pauses   []poisonPause
	failedAt time.Duration
	failed   string // the coordinator line marking P PERMANENTLY_FAILED
	resumed  time.Duration
}

func (h *harness) runPoison(ctx context.Context) error {
	pr := &poisonRun{}
	h.pr = pr

	// pauseIfRunning stops w if it has started P, and records the pause. It
	// reports whether it stopped w.
	pauseIfRunning := func(w *proc) (bool, error) {
		for _, l := range readLines(w.log) {
			m := executeRe.FindStringSubmatch(l)
			if m == nil || (pr.job != "" && m[1] != pr.job) {
				continue
			}
			if pr.job == "" {
				pr.job = m[1]
			}
			if err := h.sig.send(w, syscall.SIGSTOP); err != nil {
				return false, err
			}
			attempt, _ := strconv.Atoi(m[2])
			pr.pauses = append(pr.pauses, poisonPause{worker: w, attempt: attempt, at: time.Since(h.start)})
			// The process is stopped, so its log is frozen. If it had already
			// recorded P's execution, the pause did not land mid-job.
			if n, l := findLine(w.log, "side effect recorded job id="+pr.job); n > 0 {
				return true, fmt.Errorf("poison: %s finished job %s before the pause landed: %s", w.role, pr.job, l)
			}
			h.logf("poison: stopped %s mid-job on attempt %d of job %s (%d of %d)",
				h.workerLabel(w), attempt, pr.job, len(pr.pauses), queue.MaxRescues)
			return true, nil
		}
		return false, nil
	}

	// 1. P is the first job any worker starts.
	var stepErr error
	ok, err := waitFor(ctx, h.opt.poll, 30*time.Second, func() bool {
		for _, w := range h.cl.workers {
			stopped, err := pauseIfRunning(w)
			if err != nil {
				stepErr = err
				return true
			}
			if stopped {
				return true
			}
		}
		return false
	})
	if err != nil {
		return err
	}
	if stepErr != nil {
		return stepErr
	}
	if !ok {
		return errors.New("poison: no worker started a job within 30s")
	}

	// 2. Stop every worker that P is dispatched to, until the coordinator
	//    gives up on it.
	ok, err = waitFor(ctx, h.opt.poll, poisonTimeout, func() bool {
		for _, c := range h.cl.coords {
			if _, l := findLine(c.log, "coordinator: job "+pr.job+" PERMANENTLY_FAILED"); l != "" {
				pr.failed, pr.failedAt = c.node+": "+l, time.Since(h.start)
				return true
			}
		}
		for _, w := range h.cl.workers {
			if h.sig.isStopped(w) {
				continue
			}
			if _, err := pauseIfRunning(w); err != nil {
				stepErr = err
				return true
			}
		}
		return false
	})
	if err != nil {
		return err
	}
	if stepErr != nil {
		return stepErr
	}
	if !ok {
		return fmt.Errorf("poison: job %s was not marked PERMANENTLY_FAILED within %s (%d dispatches stopped)",
			pr.job, poisonTimeout, len(pr.pauses))
	}
	h.logf("poison: coordinator gave up on job %s after %d stopped dispatches (%s)", pr.job, len(pr.pauses), pr.failed)

	// 3. Let the held workers finish late.
	if err := h.sig.resumeAll(); err != nil {
		return err
	}
	pr.resumed = time.Since(h.start)
	h.logf("poison: resumed all %d stopped workers", len(pr.pauses))
	return nil
}

// reportPoison prints the scenario's timeline, P's final row, and every log
// line that mentions P.
func (h *harness) reportPoison(st *state) {
	pr := h.pr
	if pr == nil || pr.job == "" {
		return
	}
	fmt.Println()
	fmt.Printf("Scenario evidence (poison), job %s:\n", pr.job)
	for i, p := range pr.pauses {
		fmt.Printf("  +%.1fs  SIGSTOP %s pid=%d mid-job on attempt %d (dispatch %d)\n",
			p.at.Seconds(), h.workerLabel(p.worker), p.worker.pid, p.attempt, i+1)
	}
	if pr.failed != "" {
		fmt.Printf("  +%.1fs  %s\n", pr.failedAt.Seconds(), pr.failed)
	}
	if pr.resumed > 0 {
		fmt.Printf("  +%.1fs  SIGCONT all %d stopped workers\n", pr.resumed.Seconds(), len(pr.pauses))
	}
	for _, r := range st.ref {
		if r.ID == pr.job {
			fmt.Printf("  final row on %s: status=%s attempt=%d retries=%d rescues=%d reason=%q\n",
				st.refNode, r.Status, r.Attempt, r.RetryCount, r.Rescues, r.Reason)
		}
	}
	h.printJobLogLines(pr.job)
}
