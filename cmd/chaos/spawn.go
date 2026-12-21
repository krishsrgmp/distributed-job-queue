package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/google/uuid"

	"job-queue/internal/client"
)

const (
	// goneTimeout bounds how long a SIGKILLed process may take to disappear.
	goneTimeout = 10 * time.Second
	// workerStartTimeout bounds how long a new worker may take to log its id.
	workerStartTimeout = 10 * time.Second
	// catchUpProof bounds how long a node may take to apply a marker job. The
	// leader's retries to a node that was down back off to about 10 s, so a
	// slow catch-up is normal well past that.
	catchUpProof = 30 * time.Second
)

// The arguments start-system.sh starts each process with. The harness starts
// replacements itself, so it needs its own copy; checkArgs compares that copy
// with the running originals at startup, so the two cannot drift apart unseen.

func coordinatorArgs(root, node string) []string {
	var peers []string
	for i, id := range nodeIDs {
		peers = append(peers, fmt.Sprintf("%s=%s@%s", id, coordinatorAddrs[i], raftAddrs[i]))
	}
	args := []string{
		"--node-id", node,
		"--peers", strings.Join(peers, ","),
		"--data-dir", filepath.Join(root, "data", node),
	}
	if node == nodeIDs[0] {
		// Ignored by a node that already has state, so a restart passes it too.
		args = append(args, "--bootstrap")
	}
	return args
}

// workerFlags are the flags start-system.sh passes on through WORKER_FLAGS.
func workerFlags(o options) []string {
	return []string{
		"--failure-rate", fmt.Sprint(o.failureRate),
		"--work-min", o.workMin.String(),
		"--work-max", o.workMax.String(),
	}
}

func workerArgs(o options) []string {
	return append([]string{"--coordinators", strings.Join(coordinatorAddrs, ",")}, workerFlags(o)...)
}

// checkArgs reports an error if p is not running with exactly args.
func checkArgs(p *proc, args []string) error {
	want := strings.Join(append([]string{p.bin}, args...), " ")
	if got := commandOf(p.pid); got != want {
		return fmt.Errorf("%s was not started the way the harness would start it; "+
			"update coordinatorArgs/workerArgs to match start-system.sh\n  running: %s\n  harness: %s", p, got, want)
	}
	return nil
}

// kill SIGKILLs p and waits until it is gone. It returns the instant just
// before the kill syscall, for timing a failover from.
//
// The death is recorded on p, never re-derived from ps: the OS could give the
// dead PID to another of our own processes, which would pass the binary check.
func (h *harness) kill(p *proc) (time.Time, error) {
	at, err := h.sig.sendAt(p, syscall.SIGKILL)
	if err != nil {
		return time.Time{}, err
	}
	p.killedAt = at
	if !waitGone(p, goneTimeout) {
		return at, fmt.Errorf("%s still exists %s after SIGKILL", p, goneTimeout)
	}
	return at, nil
}

// waitGone waits until p's PID no longer exists. A child of the harness stays a
// zombie until it is reaped, so for one of those it waits for the reaping.
func waitGone(p *proc, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	if p.exited != nil {
		select {
		case <-p.exited:
			return true
		case <-time.After(timeout):
			return false
		}
	}
	for !errors.Is(syscall.Kill(p.pid, 0), syscall.ESRCH) {
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(time.Millisecond)
	}
	return true
}

// launch starts p's binary with args, the way start-system.sh does: from the
// repository root, with output going straight to p's log file. It records the
// PID in .pids at once, so stop-system.sh can stop the process even if the
// harness dies. pidsRole is the role start-system.sh writes there.
//
// On error nothing it started is left running.
func (h *harness) launch(p *proc, pidsRole string, args []string, logMode int) error {
	logFile, err := os.OpenFile(p.log, os.O_CREATE|os.O_WRONLY|logMode, 0o644)
	if err != nil {
		return fmt.Errorf("start %s: %w", p.role, err)
	}
	defer logFile.Close() // the child keeps its own descriptor

	cmd := exec.Command(p.bin, args...)
	cmd.Dir = h.root // the worker's --effects-dir default is relative
	cmd.Stdout, cmd.Stderr = logFile, logFile
	// Own process group, so a Ctrl-C reaches only the harness.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("start %s: %w", p.role, err)
	}
	p.pid = cmd.Process.Pid

	// Reap the child whenever it exits, so it never lingers as a zombie.
	exited := make(chan struct{})
	p.exited = exited
	go func() {
		cmd.Wait()
		p.exitState = cmd.ProcessState.String()
		close(exited)
	}()

	if err := appendPid(h.root, pidsRole, p.pid); err != nil {
		err = fmt.Errorf("record %s in .pids: %w", p, err)
		if _, kerr := h.kill(p); kerr != nil {
			err = errors.Join(err, kerr)
		}
		return err
	}
	h.logf("started %s log=%s", p, h.rel(p.log))
	return nil
}

// appendPid adds one line to .pids. It never creates the file: without it there
// is no cluster of ours to add to.
func appendPid(root, role string, pid int) error {
	f, err := os.OpenFile(filepath.Join(root, ".pids"), os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(f, "%s %d\n", role, pid)
	return errors.Join(err, f.Close())
}

// startWorker starts one more worker and waits for it to log its id. It joins
// the end of cl.workers and of .pids, so the k-th worker still logs to
// worker-k.log. Dead workers keep their place, and their logs still count.
func (h *harness) startWorker(ctx context.Context) (*proc, error) {
	w := newWorkerProc(h.root, len(h.cl.workers)+1)
	if err := h.launch(w, "worker", workerArgs(h.opt), os.O_TRUNC); err != nil {
		return nil, err
	}
	h.cl.workers = append(h.cl.workers, w)

	ok, err := waitFor(ctx, h.opt.poll, workerStartTimeout, func() bool {
		h.workerIDs[w] = workerID(w)
		return h.workerIDs[w] != "" || w.hasExited()
	})
	if err != nil {
		return nil, err
	}
	if !ok || h.workerIDs[w] == "" {
		return nil, fmt.Errorf("%s did not log its id (%s)", w, w.condition())
	}
	return w, nil
}

// restartCoordinator starts node again after the harness killed it, on the same
// data and appending to the same log. The new process replaces the old one in
// cl.coords, since both share that log.
//
// It returns once the process is started, not once it has caught up. Use
// proveCaughtUp for that.
func (h *harness) restartCoordinator(node string) (*proc, error) {
	for i, old := range h.cl.coords {
		if old.node != node {
			continue
		}
		if old.killedAt.IsZero() {
			return nil, fmt.Errorf("restart %s: the harness has not killed it", old)
		}
		c := newCoordinatorProc(h.root, node)
		c.logStart = len(readLines(c.log))
		if err := h.launch(c, c.role, coordinatorArgs(h.root, node), os.O_APPEND); err != nil {
			return nil, err
		}
		h.cl.coords[i] = c
		return c, nil
	}
	return nil, fmt.Errorf("restart: no coordinator %q", node)
}

// proveCaughtUp submits a new job and waits for it to reach each named node's
// database. Entries apply in log order, so that row proves the node has applied
// everything before it too. Comparing existing rows would prove nothing: a
// restarted node's old database is still on disk before replay begins.
//
// The marker is a real job, so it must also finish like any other.
func (h *harness) proveCaughtUp(ctx context.Context, nodes ...string) error {
	// A fresh client, so its connections carry no backoff from an outage.
	c, err := client.New(coordinatorAddrs)
	if err != nil {
		return err
	}
	defer c.Close()

	callCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	id, _, err := c.SubmitWithKey(callCtx, uuid.NewString(), []byte("chaos-marker"), 0)
	if err != nil {
		return fmt.Errorf("submit catch-up marker: %w", err)
	}
	h.submitted = append(h.submitted, id)

	start := time.Now()
	if err := h.waitForRow(ctx, id, catchUpProof, nodes); err != nil {
		return err
	}
	h.logf("caught up: %s applied marker job %s within %.1fs", strings.Join(nodes, ", "), short(id), time.Since(start).Seconds())
	return nil
}

// waitForRow waits until every named node's database holds job id.
func (h *harness) waitForRow(ctx context.Context, id string, timeout time.Duration, nodes []string) error {
	if len(nodes) == 0 {
		return errors.New("no nodes named to catch up")
	}
	var missing []string
	ok, err := waitFor(ctx, h.opt.poll, timeout, func() bool {
		missing = nil
		for _, n := range nodes {
			// A node that is still starting may have an unreadable database;
			// that counts as not caught up yet.
			if rows, err := snapshot(dbPath(h.root, n)); err != nil || !hasRow(rows, id) {
				missing = append(missing, n)
			}
		}
		return len(missing) == 0
	})
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("marker job %s not applied within %s on %s", id, timeout, strings.Join(missing, ", "))
	}
	return nil
}

func hasRow(rows []row, id string) bool {
	for _, r := range rows {
		if r.ID == id {
			return true
		}
	}
	return false
}
