// Command chaos starts the cluster, submits a small batch of jobs, injects a
// fault, and checks the invariants the queue is supposed to hold:
//
//  1. every job ends COMPLETED or PERMANENTLY_FAILED, within a deadline;
//  2. the coordinator accepts at most one completion per job, and only from
//     the job's final attempt (the fencing token);
//  3. each completed job has exactly one applied effect in the shared store
//     (the work itself may have run more than once: executions and applied
//     effects are reported separately);
//  4. all three nodes are live and their databases hold identical rows;
//  5. every heartbeat rescue is accounted for by a fault the harness injected.
//
// It also fails the run if any process died without the harness killing it.
//
// It is the yardstick for the fencing work, so it reports evidence for every
// verdict, not just pass/fail.
//
// Process discipline: the harness signals and kills only exact PIDs from
// .pids, checks each PID is still one of our binaries before signaling it, and
// resumes anything it stopped on every exit path, including Ctrl-C and errors.
// A process it starts itself goes into .pids too, so stop-system.sh stops it.
// There is deliberately no log.Fatal or os.Exit below main: every exit goes
// through run's single return so the deferred cleanup always runs.
//
// Usage (from the repository root, with no cluster running):
//
//	go run ./cmd/chaos --scenario none
//	go run ./cmd/chaos --scenario worker-pause
//	go run ./cmd/chaos --scenario leader-pause
//	go run ./cmd/chaos --scenario leader-pause --leader-hold 15s
//	go run ./cmd/chaos --scenario poison
//	go run ./cmd/chaos --scenario worker-kill
//	go run ./cmd/chaos --scenario leader-kills
//	go run ./cmd/chaos --scenario follower-kill
//	go run ./cmd/chaos --scenario quorum-loss
//	go run ./cmd/chaos --scenario failover-time
//
// Each run wipes data/ and logs/ before starting the cluster.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"job-queue/internal/client"
	"job-queue/internal/queue"
)

// Exit codes.
const (
	exitPass  = 0 // every check passed
	exitFail  = 1 // the run completed and at least one check failed
	exitError = 2 // the harness itself could not complete the run
)

// start-system.sh's fixed topology, in node order.
var (
	nodeIDs          = []string{"node1", "node2", "node3"}
	coordinatorAddrs = []string{"127.0.0.1:50051", "127.0.0.1:50052", "127.0.0.1:50053"}
	raftAddrs        = []string{"127.0.0.1:51051", "127.0.0.1:51052", "127.0.0.1:51053"}
)

var scenarios = map[string]bool{
	"none": true, "worker-pause": true, "leader-pause": true, "poison": true,
	"worker-kill": true, "leader-kills": true, "follower-kill": true,
	"quorum-loss": true, "failover-time": true,
}

// size is how big a scenario's run is, unless a flag says otherwise.
type size struct {
	jobs, workers    int
	workMin, workMax time.Duration
	deadline         time.Duration
}

// scenarioSizes holds every scenario's defaults. A row alone does not make a
// scenario runnable; it must be in scenarios too.
var scenarioSizes = map[string]size{
	"none":         {20, 3, 4 * time.Second, 6 * time.Second, 3 * time.Minute},
	"worker-pause": {20, 3, 4 * time.Second, 6 * time.Second, 3 * time.Minute},
	"leader-pause": {20, 3, 4 * time.Second, 6 * time.Second, 3 * time.Minute},
	// poison holds workers stopped across several reclaims.
	"poison": {20, 3, 4 * time.Second, 6 * time.Second, 5 * time.Minute},

	"worker-kill":   {500, 4, 1 * time.Second, 3 * time.Second, 12 * time.Minute},
	"leader-kills":  {200, 4, 1 * time.Second, 3 * time.Second, 6 * time.Minute},
	"follower-kill": {600, 4, 1 * time.Second, 3 * time.Second, 12 * time.Minute},
	"quorum-loss":   {100, 4, 1 * time.Second, 3 * time.Second, 6 * time.Minute},
	"failover-time": {20, 4, 1 * time.Second, 3 * time.Second, 15 * time.Minute},
}

// applySize fills in every size option whose flag was not given.
func applySize(o *options, sz size, given map[string]bool) {
	if !given["jobs"] {
		o.jobs = sz.jobs
	}
	if !given["workers"] {
		o.workers = sz.workers
	}
	if !given["work-min"] {
		o.workMin = sz.workMin
	}
	if !given["work-max"] {
		o.workMax = sz.workMax
	}
	if !given["deadline"] {
		o.deadline = sz.deadline
	}
}

type options struct {
	root        string
	scenario    string
	jobs        int
	workers     int
	failureRate float64
	workMin     time.Duration
	workMax     time.Duration
	poll        time.Duration
	deadline    time.Duration
	idleTimeout time.Duration
	catchUp     time.Duration
	keep        bool

	killEvery time.Duration // worker-kill only
	trials    int           // failover-time only
	// leaderHold is leader-pause only: how long the old leader stays stopped once
	// another node leads.
	leaderHold time.Duration
	seed       int64 // worker-kill and failover-time
}

func parseFlags(args []string) (options, error) {
	var o options
	fs := flag.NewFlagSet("chaos", flag.ContinueOnError)
	fs.StringVar(&o.root, "root", ".", "repository root (holds start-system.sh)")
	fs.StringVar(&o.scenario, "scenario", "none", "fault to inject: none | worker-pause | leader-pause | poison | worker-kill | leader-kills | follower-kill | quorum-loss | failover-time")
	// These five default to the scenario's own size, so they show no default here.
	fs.IntVar(&o.jobs, "jobs", 0, "jobs to submit (default: the scenario's)")
	fs.IntVar(&o.workers, "workers", 0, "workers to start (default: the scenario's)")
	fs.Float64Var(&o.failureRate, "failure-rate", 0, "worker --failure-rate")
	fs.DurationVar(&o.workMin, "work-min", 0, "worker --work-min (default: the scenario's)")
	fs.DurationVar(&o.workMax, "work-max", 0, "worker --work-max (default: the scenario's)")
	fs.DurationVar(&o.poll, "poll", 100*time.Millisecond, "how often to poll logs and databases")
	fs.DurationVar(&o.deadline, "deadline", 0,
		"after submission, how long every job has to become COMPLETED or PERMANENTLY_FAILED (default: the scenario's)")
	fs.DurationVar(&o.idleTimeout, "idle-timeout", 30*time.Second,
		"after the jobs are terminal, how long to wait for every worker to go idle")
	fs.DurationVar(&o.catchUp, "catch-up", 30*time.Second,
		"how long to wait for every live node's database to match")
	fs.DurationVar(&o.killEvery, "kill-every", 10*time.Second, "worker-kill: average time between kills")
	fs.Int64Var(&o.seed, "seed", 0, "worker-kill: fixes when each kill falls and which slot it hits; failover-time: fixes the waits between trials (default: from the clock)")
	fs.IntVar(&o.trials, "trials", 20, "failover-time: how many times to kill the leader")
	fs.DurationVar(&o.leaderHold, "leader-hold", 0, "leader-pause: how long to keep the old leader stopped after another node is elected")
	fs.BoolVar(&o.keep, "keep", false, "leave the cluster running afterwards (stopped processes are still resumed)")
	if err := fs.Parse(args); err != nil {
		return o, err
	}
	if !scenarios[o.scenario] {
		return o, fmt.Errorf("unknown --scenario %q", o.scenario)
	}
	given := map[string]bool{}
	fs.Visit(func(f *flag.Flag) { given[f.Name] = true })
	applySize(&o, scenarioSizes[o.scenario], given)
	if o.jobs < 1 || o.workers < 2 {
		return o, errors.New("need --jobs >= 1 and --workers >= 2")
	}
	if o.killEvery <= 0 {
		return o, errors.New("need --kill-every > 0")
	}
	if o.trials < 1 {
		return o, errors.New("need --trials >= 1")
	}
	if o.leaderHold < 0 {
		return o, errors.New("need --leader-hold >= 0")
	}
	if !given["seed"] {
		o.seed = time.Now().UnixMilli()
	}
	if o.scenario == "poison" {
		// Every worker that runs the job stays stopped, so each rescue needs a
		// fresh worker to dispatch to.
		if o.workers < queue.MaxRescues {
			return o, fmt.Errorf("--scenario poison needs --workers >= %d (one per rescue)", queue.MaxRescues)
		}
	}
	return o, nil
}

func main() {
	os.Exit(run())
}

// harness holds one run's state.
type harness struct {
	opt   options
	root  string
	start time.Time
	sig   *signaler

	started   bool // start-system.sh was invoked, so cleanup must stop the cluster
	cl        *cluster
	workerIDs map[*proc]string // worker proc -> id printed in its log prefix

	submitted     []string // job ids, in submission order
	firstKey      string   // job 1's idempotency key and payload
	firstPayload  []byte
	submittedAt   time.Time
	terminalOK    bool
	terminalAfter time.Duration
	workersIdle   bool
	caughtUp      bool

	outages []outage // every loss of leader or quorum the harness caused, for check 5

	wp *workerPause  // set by the worker-pause scenario
	lp *leaderPause  // set by the leader-pause scenario
	pr *poisonRun    // set by the poison scenario
	wk *workerKill   // set by the worker-kill scenario
	lk *leaderKills  // set by the leader-kills scenario
	fk *followerKill // set by the follower-kill scenario
	ql *quorumLoss   // set by the quorum-loss scenario
	ft *failoverTime // set by the failover-time scenario
}

func (h *harness) logf(format string, args ...any) {
	fmt.Printf("[chaos +%6.1fs] %s\n", time.Since(h.start).Seconds(), fmt.Sprintf(format, args...))
}

// run is the harness's only exit path. Cleanup is deferred before anything is
// started, so it runs on success, on error, on panic and on Ctrl-C.
func run() (code int) {
	opt, err := parseFlags(os.Args[1:])
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return exitPass
		}
		fmt.Fprintf(os.Stderr, "chaos: %v\n", err)
		return exitError
	}
	root, err := filepath.Abs(opt.root)
	if err != nil {
		fmt.Fprintf(os.Stderr, "chaos: %v\n", err)
		return exitError
	}

	h := &harness{opt: opt, root: root, start: time.Now(), workerIDs: map[*proc]string{}}
	h.sig = newSignaler(h.logf)

	// Catch Ctrl-C and friends as a context cancellation instead of letting
	// them kill the process outright. stop() runs last, after cleanup, so a
	// second Ctrl-C during cleanup cannot cut it short.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM, syscall.SIGHUP)
	defer stop()
	defer func() {
		if err := h.cleanup(); err != nil {
			h.logf("CLEANUP ERROR: %v", err)
			if code == exitPass || code == exitFail {
				code = exitError
			}
		}
	}()

	if err := h.execute(ctx); err != nil {
		if ctx.Err() != nil {
			h.logf("interrupted: %v", err)
		} else {
			h.logf("ERROR: %v", err)
		}
		for _, l := range h.unexpectedExits() {
			h.logf("  %s", l)
		}
		return exitError
	}

	results := h.check()
	return h.report(results)
}

// execute runs one scenario end to end, up to the point where the checks can
// read a settled cluster.
func (h *harness) execute(ctx context.Context) error {
	h.logf("scenario=%s jobs=%d workers=%d failure-rate=%v work=%s-%s",
		h.opt.scenario, h.opt.jobs, h.opt.workers, h.opt.failureRate, h.opt.workMin, h.opt.workMax)

	if err := h.startCluster(ctx); err != nil {
		return err
	}
	if err := h.submit(ctx); err != nil {
		return err
	}

	switch h.opt.scenario {
	case "none":
		h.logf("no fault injected")
	case "worker-pause":
		if err := h.runWorkerPause(ctx); err != nil {
			return err
		}
	case "leader-pause":
		if err := h.runLeaderPause(ctx); err != nil {
			return err
		}
	case "poison":
		if err := h.runPoison(ctx); err != nil {
			return err
		}
	case "worker-kill":
		if err := h.runWorkerKill(ctx); err != nil {
			return err
		}
	case "leader-kills":
		if err := h.runLeaderKills(ctx); err != nil {
			return err
		}
	case "follower-kill":
		if err := h.runFollowerKill(ctx); err != nil {
			return err
		}
	case "quorum-loss":
		if err := h.runQuorumLoss(ctx); err != nil {
			return err
		}
	case "failover-time":
		if err := h.runFailoverTime(ctx); err != nil {
			return err
		}
	}

	return h.settle(ctx)
}

// startCluster wipes the previous run's state and runs start-system.sh.
func (h *harness) startCluster(ctx context.Context) error {
	script := filepath.Join(h.root, "start-system.sh")
	if _, err := os.Stat(script); err != nil {
		return fmt.Errorf("--root %s has no start-system.sh: %w", h.root, err)
	}
	// Never touch a cluster we did not start: with .pids present, refuse
	// before setting h.started, so cleanup leaves it alone too.
	if _, err := os.Stat(filepath.Join(h.root, ".pids")); err == nil {
		return errors.New(".pids exists, so a cluster may be running; stop it with ./stop-system.sh first")
	}

	for _, dir := range []string{"data", "logs"} {
		if err := os.RemoveAll(filepath.Join(h.root, dir)); err != nil {
			return fmt.Errorf("wipe %s: %w", dir, err)
		}
	}
	h.logf("wiped data/ and logs/")

	flags := strings.Join(workerFlags(h.opt), " ")
	cmd := exec.Command(script, strconv.Itoa(h.opt.workers))
	cmd.Dir = h.root
	cmd.Env = append(os.Environ(), "WORKER_FLAGS="+flags)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	// Own process group: a Ctrl-C at the terminal reaches only the harness,
	// which then tears the cluster down itself, in order.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}

	h.started = true
	h.logf("running start-system.sh %d with WORKER_FLAGS=%q", h.opt.workers, flags)
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("start-system.sh: %w", err)
	}

	cl, err := loadPids(h.root)
	if err != nil {
		return fmt.Errorf("read .pids: %w", err)
	}
	h.cl = cl
	if len(cl.coords) != len(nodeIDs) || len(cl.workers) != h.opt.workers {
		return fmt.Errorf(".pids lists %d coordinators and %d workers, want %d and %d",
			len(cl.coords), len(cl.workers), len(nodeIDs), h.opt.workers)
	}
	for _, p := range cl.all() {
		if ok, cmdline := isOurs(p); !ok {
			return fmt.Errorf("%s is not running our binary (cmd: %q)", p, cmdline)
		}
		args := workerArgs(h.opt)
		if p.node != "" {
			args = coordinatorArgs(h.root, p.node)
		}
		if err := checkArgs(p, args); err != nil {
			return err
		}
	}

	// A worker's id appears in its log once it starts; wait for all of them.
	ok, err := waitFor(ctx, h.opt.poll, 10*time.Second, func() bool {
		for _, w := range cl.workers {
			if h.workerIDs[w] == "" {
				h.workerIDs[w] = workerID(w)
			}
			if h.workerIDs[w] == "" {
				return false
			}
		}
		return true
	})
	if err != nil {
		return err
	}
	if !ok {
		return errors.New("not every worker logged its id within 10s")
	}
	for _, p := range cl.coords {
		h.logf("  %-18s pid=%-6d log=%s", p.role, p.pid, h.rel(p.log))
	}
	for _, w := range cl.workers {
		h.logf("  %-18s pid=%-6d id=%s log=%s", w.role, w.pid, h.workerIDs[w], h.rel(w.log))
	}
	return nil
}

// submit sends the batch through the leader-following client, each job with
// its own idempotency key, then probes submit deduplication on the live
// cluster (see probeDedup).
func (h *harness) submit(ctx context.Context) error {
	c, err := client.New(coordinatorAddrs)
	if err != nil {
		return err
	}
	defer c.Close()

	for i := 1; i <= h.opt.jobs; i++ {
		// One key per logical job, made before the client's retry loop.
		key := uuid.NewString()
		payload := []byte(fmt.Sprintf("chaos-%02d", i))
		callCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
		id, _, err := c.SubmitWithKey(callCtx, key, payload, 0)
		cancel()
		if err != nil {
			return fmt.Errorf("submit job %d: %w", i, err)
		}
		if i == 1 {
			h.firstKey, h.firstPayload = key, payload
		}
		h.submitted = append(h.submitted, id)
	}
	h.submittedAt = time.Now()
	h.logf("submitted %d jobs", len(h.submitted))
	return h.probeDedup(ctx, c, h.firstKey, h.firstPayload)
}

// probeDedup resubmits the first job with its own key, which must return that
// job's id marked deduplicated, and then reuses the key with a different
// payload, which must be refused with AlreadyExists. Neither may create a job;
// check 1 fails on any row this run did not submit, so an extra job would show
// up there. A probe that gets the wrong answer stops the run.
func (h *harness) probeDedup(ctx context.Context, c *client.Client, key string, payload []byte) error {
	want := h.submitted[0]

	callCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	id, dedup, err := c.SubmitWithKey(callCtx, key, payload, 0)
	cancel()
	if err != nil {
		return fmt.Errorf("submit dedup probe: resubmitting job 1 with its key: %w", err)
	}
	if id != want || !dedup {
		return fmt.Errorf("submit dedup probe: resubmitting job 1 with its key returned id=%s deduplicated=%t, want id=%s deduplicated=true",
			id, dedup, want)
	}
	h.logf("submit dedup probe: job 1 resubmitted with its key -> same id %s, deduplicated=true", short(id))

	callCtx, cancel = context.WithTimeout(ctx, 15*time.Second)
	id, _, err = c.SubmitWithKey(callCtx, key, []byte("chaos-probe-different-payload"), 0)
	cancel()
	if status.Code(err) != codes.AlreadyExists {
		return fmt.Errorf("submit dedup probe: reusing job 1's key with a different payload returned id=%q err=%v, want AlreadyExists",
			id, err)
	}
	h.logf("submit dedup probe: job 1's key with a different payload -> refused: %v", err)
	return nil
}

// settle waits until the cluster has nothing left in flight: every job
// terminal, every worker back in its poll loop, every live node caught up.
// Timeouts here are recorded, not returned: the checks report them.
func (h *harness) settle(ctx context.Context) error {
	// A scenario must resume what it stopped. If one did not, resume it now so
	// the cluster can settle, and say so loudly.
	if err := h.sig.resumeAll(); err != nil {
		return err
	}

	remaining := time.Until(h.submittedAt.Add(h.opt.deadline))
	ok, err := waitFor(ctx, h.opt.poll, remaining, h.jobsTerminal)
	if err != nil {
		return err
	}
	h.terminalOK, h.terminalAfter = ok, time.Since(h.submittedAt)
	if ok {
		h.logf("every job terminal on at least one node, %.1fs after submission", h.terminalAfter.Seconds())
	} else {
		h.logf("deadline %s passed with jobs still not terminal", h.opt.deadline)
	}

	// Workers write their side-effect record before reporting, so wait until
	// each is back polling before counting records and acknowledgments.
	h.workersIdle, err = waitFor(ctx, h.opt.poll, h.opt.idleTimeout, func() bool {
		for _, w := range h.liveWorkers() {
			if !workerIdle(w) {
				return false
			}
		}
		return true
	})
	if err != nil {
		return err
	}
	if h.workersIdle {
		h.logf("every live worker is idle")
	} else {
		h.logf("WARNING: not every worker went idle within %s; records may still be in flight", h.opt.idleTimeout)
	}

	// Followers learn of the last commits on the leader's next append, so give
	// them time to apply before comparing.
	h.caughtUp, err = waitFor(ctx, h.opt.poll, h.opt.catchUp, func() bool {
		live := h.liveCoords()
		if len(live) == 0 {
			return false
		}
		ref, err := snapshot(dbPath(h.root, live[0].node))
		if err != nil {
			return false
		}
		for _, p := range live[1:] {
			rows, err := snapshot(dbPath(h.root, p.node))
			if err != nil || !equalRows(ref, rows) {
				return false
			}
		}
		return true
	})
	if err != nil {
		return err
	}
	if h.caughtUp {
		h.logf("every live node's database matches")
	} else {
		h.logf("live nodes' databases still differ after %s", h.opt.catchUp)
	}
	return nil
}

// jobsTerminal reports whether some live node shows every submitted job
// terminal.
func (h *harness) jobsTerminal() bool {
	for _, p := range h.liveCoords() {
		if rows, err := snapshot(dbPath(h.root, p.node)); err == nil && allTerminal(rows, h.submitted) {
			return true
		}
	}
	return false
}

// liveCoords returns coordinators that are running our binary and are not
// held stopped by the harness.
func (h *harness) liveCoords() []*proc {
	var out []*proc
	for _, p := range h.cl.coords {
		if alive(p) && !h.sig.isStopped(p) {
			out = append(out, p)
		}
	}
	return out
}

func (h *harness) liveWorkers() []*proc {
	var out []*proc
	for _, w := range h.cl.workers {
		if alive(w) && !h.sig.isStopped(w) {
			out = append(out, w)
		}
	}
	return out
}

// unexpectedExits describes every process that is gone although the harness
// never killed it.
func (h *harness) unexpectedExits() []string {
	if h.cl == nil {
		return nil
	}
	var out []string
	for _, p := range h.cl.all() {
		if !p.killedAt.IsZero() || alive(p) {
			continue
		}
		last := "(log is empty)"
		if lines := readLines(p.log); len(lines) > 0 {
			last = lines[len(lines)-1]
		}
		out = append(out, fmt.Sprintf("%s died without the harness killing it (%s); last line of %s: %s",
			p, p.condition(), h.rel(p.log), last))
	}
	return out
}

// cleanup resumes anything the harness stopped, then stops the cluster it
// started (unless --keep) and confirms that every PID in .pids is gone. It
// never touches a cluster it did not start.
func (h *harness) cleanup() error {
	var errs []error
	if err := h.sig.resumeAll(); err != nil {
		errs = append(errs, err)
	}
	if !h.started {
		return errors.Join(errs...)
	}
	if h.opt.keep {
		h.logf("--keep: leaving the cluster running; stop it with ./stop-system.sh")
		return errors.Join(errs...)
	}
	if _, err := os.Stat(filepath.Join(h.root, ".pids")); err != nil {
		// start-system.sh failed before recording anything.
		return errors.Join(errs...)
	}
	// Read .pids before stop-system.sh deletes it. It lists every process of
	// the run, including replacements and restarted nodes.
	recorded, err := loadPids(h.root)
	if err != nil {
		errs = append(errs, fmt.Errorf("read .pids: %w", err))
	}
	h.logf("stopping the cluster with stop-system.sh")
	cmd := exec.Command(filepath.Join(h.root, "stop-system.sh"))
	cmd.Dir = h.root
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	if err := cmd.Run(); err != nil {
		errs = append(errs, fmt.Errorf("stop-system.sh: %w", err))
	}
	if recorded != nil {
		var left []string
		for _, p := range recorded.all() {
			// A PID that still exists but is not ours was recycled.
			if !waitGone(p, goneTimeout) && alive(p) {
				left = append(left, p.String())
			}
		}
		if len(left) > 0 {
			errs = append(errs, fmt.Errorf("still running after stop-system.sh: %s", strings.Join(left, ", ")))
		} else {
			h.logf("confirmed gone: all %d processes recorded in .pids", len(recorded.all()))
		}
	}
	return errors.Join(errs...)
}

// rel shortens a path under the repository root for display.
func (h *harness) rel(path string) string {
	if r, err := filepath.Rel(h.root, path); err == nil && !strings.HasPrefix(r, "..") {
		return r
	}
	return path
}
