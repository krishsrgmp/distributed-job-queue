package main

import (
	"context"
	"errors"
	"fmt"
	"syscall"
	"time"
)

// Worker-pause timing. The watchdog reclaims a job after heartbeatTimeout
// (10 s) plus up to one watchdog tick (5 s), so the worker stays stopped for
// at least minWorkerPause. Requeued jobs go to the back of the queue, so the
// second worker may only reach it well after that; reclaimTimeout bounds the
// whole wait.
const (
	minWorkerPause = 15 * time.Second
	reclaimTimeout = 3 * time.Minute
)

// workerPause records what the worker-pause scenario did, for the report.
type workerPause struct {
	job       string
	stale     *proc // the worker that was paused
	second    *proc // the worker that received the job after the requeue
	pausedAt  time.Duration
	requeueAt time.Duration
	requeue   string // the coordinator log line that requeued the job
	receiveAt time.Duration
	receive   string
	resumedAt time.Duration

	// At the moment of SIGCONT: had the second worker already finished the
	// work (recorded its side effect)? It must not have, for the stale
	// worker's completion to land while the job is still RUNNING.
	secondDoneAtResume bool
}

// runWorkerPause pauses a worker mid-job, waits for the watchdog to hand its
// job to another worker, and resumes it while that worker is still running
// the job. Every exit path leaves the worker resumed: on success here, on
// error or interrupt through cleanup's resumeAll.
func (h *harness) runWorkerPause(ctx context.Context) error {
	wp := &workerPause{}
	h.wp = wp

	// 1. Catch the first worker to start executing a job, and stop it at once.
	//    Jobs last 4-6 s, so the ~100 ms poll lands well inside the job.
	ok, err := waitFor(ctx, h.opt.poll, 30*time.Second, func() bool {
		for _, w := range h.cl.workers {
			for _, l := range readLines(w.log) {
				if m := executeRe.FindStringSubmatch(l); m != nil {
					wp.stale, wp.job = w, m[1]
					return true
				}
			}
		}
		return false
	})
	if err != nil {
		return err
	}
	if !ok {
		return errors.New("worker-pause: no worker started a job within 30s")
	}
	if err := h.sig.send(wp.stale, syscall.SIGSTOP); err != nil {
		return err
	}
	wp.pausedAt = time.Since(h.start)
	h.logf("worker-pause: stopped %s while executing job %s", h.workerLabel(wp.stale), wp.job)

	// The process is stopped, so its log is now frozen. If it had already
	// written the side effect, the pause did not land mid-job.
	if n, l := findLine(wp.stale.log, "side effect recorded job id="+wp.job); n > 0 {
		return fmt.Errorf("worker-pause: %s finished job before the pause landed: %s", wp.stale.role, l)
	}

	// 2. Keep it stopped until the watchdog has requeued the job, another
	//    worker has received it, and at least minWorkerPause has passed.
	ok, err = waitFor(ctx, h.opt.poll, reclaimTimeout, func() bool {
		if wp.requeue == "" {
			for _, c := range h.cl.coords {
				if _, l := findLine(c.log, "coordinator: requeued", wp.job); l != "" {
					wp.requeue, wp.requeueAt = c.node+": "+l, time.Since(h.start)
					h.logf("worker-pause: watchdog requeued job %s (%s)", wp.job, wp.requeue)
					break
				}
			}
		}
		if wp.second == nil {
			for _, w := range h.cl.workers {
				if w == wp.stale {
					continue
				}
				if _, l := findLine(w.log, "worker: received job id="+wp.job); l != "" {
					wp.second, wp.receive, wp.receiveAt = w, l, time.Since(h.start)
					h.logf("worker-pause: %s received job %s", h.workerLabel(w), wp.job)
					break
				}
			}
		}
		return wp.requeue != "" && wp.second != nil &&
			time.Since(h.start)-wp.pausedAt >= minWorkerPause
	})
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("worker-pause: job %s not requeued and re-received within %s (requeued=%t received=%t)",
			wp.job, reclaimTimeout, wp.requeue != "", wp.second != nil)
	}

	// 3. Resume the stale worker straight away, while the second worker is
	//    still mid-job, and record whether that held.
	n, _ := findLine(wp.second.log, "side effect recorded job id="+wp.job)
	wp.secondDoneAtResume = n > 0
	if err := h.sig.send(wp.stale, syscall.SIGCONT); err != nil {
		return err
	}
	wp.resumedAt = time.Since(h.start)
	h.logf("worker-pause: resumed %s after %.1fs stopped; %s still mid-job: %t",
		h.workerLabel(wp.stale), (wp.resumedAt - wp.pausedAt).Seconds(),
		h.workerLabel(wp.second), !wp.secondDoneAtResume)
	return nil
}

// reportWorkerPause prints the scenario's timeline and every log line that
// mentions the paused job.
func (h *harness) reportWorkerPause() {
	wp := h.wp
	if wp == nil || wp.stale == nil {
		return
	}
	fmt.Println()
	fmt.Printf("Scenario evidence (worker-pause), job %s:\n", wp.job)
	fmt.Printf("  +%.1fs  SIGSTOP %s pid=%d mid-job\n", wp.pausedAt.Seconds(), h.workerLabel(wp.stale), wp.stale.pid)
	if wp.requeue != "" {
		fmt.Printf("  +%.1fs  requeue seen: %s\n", wp.requeueAt.Seconds(), wp.requeue)
	}
	if wp.second != nil {
		fmt.Printf("  +%.1fs  %s: %s\n", wp.receiveAt.Seconds(), h.workerLabel(wp.second), wp.receive)
	}
	if wp.resumedAt > 0 {
		fmt.Printf("  +%.1fs  SIGCONT %s after %.1fs stopped; second worker had already recorded its side effect: %t\n",
			wp.resumedAt.Seconds(), h.workerLabel(wp.stale), (wp.resumedAt - wp.pausedAt).Seconds(), wp.secondDoneAtResume)
	}

	h.printJobLogLines(wp.job)
}

// printJobLogLines prints every worker and coordinator log line that mentions
// job, grouped by log.
func (h *harness) printJobLogLines(job string) {
	fmt.Println()
	fmt.Println("  Log lines mentioning the job:")
	for _, l := range h.jobLogLines(job) {
		fmt.Printf("  %s\n", l)
	}
}

func (h *harness) jobLogLines(job string) []string {
	var out []string
	add := func(label string, p *proc) {
		lines := linesWith(p.log, job)
		if len(lines) == 0 {
			return
		}
		out = append(out, fmt.Sprintf("%s (%s):", label, h.rel(p.log)))
		for _, l := range lines {
			out = append(out, "  "+l)
		}
	}
	for _, w := range h.cl.workers {
		add(h.workerLabel(w), w)
	}
	for _, c := range h.cl.coords {
		add(c.role, c)
	}
	return out
}
