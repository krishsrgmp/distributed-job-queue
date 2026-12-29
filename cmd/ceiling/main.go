// Command ceiling measures how many jobs per second the coordinator can hand out
// and complete when the workers are not the limit.
//
// The load test cannot show this: an idle worker sleeps 2 s, completions are
// noticed every 200 ms, and submitting overlaps with working. Here every job is
// submitted first, untimed. Then C pollers start together and each repeats the
// worker's steps with no simulated work until the queue is empty. The time runs
// from the start to the last acknowledged completion.
//
// Three modes:
//
//	coordinator  PollJob, CompleteJob
//	full         PollJob, execution record, shared effect store, CompleteJob
//	store        shared effect store only
//
// Store mode needs no cluster, only a new --effects-dir. It shows how fast the
// store is with nothing else using the disk. Two options add back one thing at a
// time: --flushers keeps the disk busy, and --pause gives each writer something
// else to do between two effects, as a poller has in full mode. The others need a new cluster with
// no workers and no jobs:
//
//	./start-system.sh 0
//
// A run fails, with exit code 1 and no result, if any step returns an error
// (including one the client would have retried), if the coordinator requeues a
// job, or if a job does not end COMPLETED on every node with, in full mode, one
// applied effect. The pollers send no heartbeats, so a job held for more than
// 10 s would be requeued.
//
// One failure has its own exit code, 3: a poller waited longer than the effect
// store's busy timeout for its lock. That is what too many pollers do to the
// store, so scripts/ceiling.sh records it as the outcome and goes on.
//
// With --summarize DIR it measures nothing. It reads the runs scripts/ceiling.sh
// saved in DIR and prints the results and where throughput stops rising. With
// --full-runs DIR as well, it compares store mode with the full mode runs there.
// --summarize-store DIR does the same for the runs scripts/store.sh saved.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"strings"
	"sync"
	"time"

	"job-queue/internal/client"
	"job-queue/internal/effects"
)

// exitStoreTimeout is the exit code for errStoreTimeout.
const exitStoreTimeout = 3

const (
	defaultCoordinators = "127.0.0.1:50051,127.0.0.1:50052,127.0.0.1:50053"
	defaultDBs          = "data/node1/jobs.db,data/node2/jobs.db,data/node3/jobs.db"

	modeCoordinator = "coordinator"
	modeFull        = "full"
	modeStore       = "store"

	submitConcurrency = 64
	submitTimeout     = 10 * time.Second

	// catchUpTimeout bounds the untimed waits for every node's database to show
	// what the leader has already acknowledged.
	catchUpTimeout = 30 * time.Second
)

type options struct {
	mode         string
	concurrency  int
	jobs         int
	minWall      time.Duration
	coordinators []string
	dbs          []string
	effectsDir   string
	pidFile      string

	// Store mode only.
	duration time.Duration // if set, stop after this long; jobs is then a limit
	flushers int
	pause    time.Duration // average, between a writer's effects
}

func main() {
	var o options
	flag.StringVar(&o.mode, "mode", "", "what each poller does per job: coordinator, full or store")
	flag.IntVar(&o.concurrency, "concurrency", 0, "number of pollers, each with its own client")
	flag.IntVar(&o.jobs, "jobs", 0, "number of jobs to submit before the timed part")
	flag.DurationVar(&o.minWall, "min-wall", 0, "fail if the timed part is shorter than this")
	coordinators := flag.String("coordinators", defaultCoordinators, "comma-separated coordinator gRPC addresses")
	dbs := flag.String("db", defaultDBs, "comma-separated SQLite files to check, one per node")
	flag.StringVar(&o.effectsDir, "effects-dir", "data/effects", "directory for the records and the shared effect store (full and store mode)")
	flag.StringVar(&o.pidFile, "pids", ".pids", "start-system.sh's PID file, to read each coordinator's CPU time")
	flag.DurationVar(&o.duration, "duration", 0, "store mode: stop after this long instead of after --jobs, which becomes a limit")
	flag.IntVar(&o.flushers, "flushers", 0, "store mode: also run this many goroutines that append to their own file and sync it, in a loop")
	flag.DurationVar(&o.pause, "pause", 0, "store mode: average wait before each effect; each wait is random, from 0.6 to 1.4 times this")
	out := flag.String("out", "", "also write the result to this file, as JSON")
	summarizeDir := flag.String("summarize", "", "print a summary of the runs saved in this directory, and measure nothing")
	fullRuns := flag.String("full-runs", "", "with --summarize: also compare its store mode runs with the full mode runs saved in this directory")
	storeDir := flag.String("summarize-store", "", "print a summary of the runs scripts/store.sh saved in this directory, and measure nothing")
	risingAt := flag.Int("rising-at", 0, "with --summarize: print only the setups (mode nodes) still rising from half this concurrency to this one")
	flag.Parse()

	if *summarizeDir != "" {
		runs, err := loadRuns(*summarizeDir)
		if err != nil {
			log.Fatalf("ceiling: %v", err)
		}
		if *risingAt > 0 {
			for _, s := range risingSetups(runs, *risingAt) {
				fmt.Println(s.mode, s.nodes)
			}
			return
		}
		printSummary(os.Stdout, runs)
		if *fullRuns != "" {
			full, err := loadRuns(*fullRuns)
			if err != nil {
				log.Fatalf("ceiling: %v", err)
			}
			printStoreComparison(os.Stdout, runs, full)
		}
		return
	}

	if *storeDir != "" {
		runs, err := loadStoreTests(*storeDir)
		if err != nil {
			log.Fatalf("ceiling: %v", err)
		}
		printStoreTests(os.Stdout, runs)
		return
	}

	if o.mode != modeStore && (o.duration != 0 || o.flushers != 0 || o.pause != 0) {
		log.Fatalf("ceiling: --duration, --flushers and --pause are for --mode %s only", modeStore)
	}
	if o.duration < 0 || o.flushers < 0 || o.pause < 0 {
		log.Fatalf("ceiling: --duration, --flushers and --pause cannot be negative")
	}
	run := measure
	switch o.mode {
	case modeCoordinator, modeFull:
	case modeStore:
		run = measureStore
	default:
		log.Fatalf("ceiling: --mode must be %s, %s or %s, got %q", modeCoordinator, modeFull, modeStore, o.mode)
	}
	if o.concurrency < 1 || o.jobs < 1 {
		log.Fatalf("ceiling: --concurrency and --jobs must be 1 or more")
	}
	o.coordinators = splitCSV(*coordinators)
	o.dbs = splitCSV(*dbs)

	r, err := run(o)
	if errors.Is(err, errStoreTimeout) {
		log.Printf("ceiling: FAILED: %v", err)
		os.Exit(exitStoreTimeout)
	}
	if err != nil {
		log.Fatalf("ceiling: FAILED: %v", err)
	}
	r.print(os.Stdout)
	if *out != "" {
		data, err := json.MarshalIndent(r, "", "  ")
		if err == nil {
			err = os.WriteFile(*out, append(data, '\n'), 0o644)
		}
		if err != nil {
			log.Fatalf("ceiling: write %s: %v", *out, err)
		}
	}
}

// measure does one run: submit, wait, time the pollers, check every job.
func measure(o options) (*result, error) {
	coordinators, err := readCoordinatorPIDs(o.pidFile)
	if err != nil {
		return nil, err
	}
	nodes, err := openNodes(o.dbs)
	if err != nil {
		return nil, err
	}
	defer closeNodes(nodes)
	for _, n := range nodes {
		rows, err := n.jobs()
		if err != nil {
			return nil, err
		}
		if len(rows) > 0 {
			return nil, fmt.Errorf("%s already holds %d jobs; start a new cluster", n.path, len(rows))
		}
	}

	pollers := make([]*poller, o.concurrency)
	for i := range pollers {
		p, err := newPoller(fmt.Sprintf("poller-%03d", i+1), o)
		if err != nil {
			return nil, err
		}
		defer p.close()
		pollers[i] = p
	}

	submitStart := time.Now()
	ids, err := submitAll(o.coordinators, o.jobs)
	if err != nil {
		return nil, err
	}
	submitTook := time.Since(submitStart)
	log.Printf("ceiling: submitted %d jobs in %s", len(ids), submitTook.Round(time.Millisecond))

	// A follower may still be applying the submits. Without this wait that work
	// would land in the timed part.
	for _, n := range nodes {
		if err := n.waitForCount(countAll, len(ids), catchUpTimeout); err != nil {
			return nil, err
		}
	}
	// Connects each client to the leader, so no dial or redirect is timed.
	for _, p := range pollers {
		if err := p.warmUp(); err != nil {
			return nil, err
		}
	}

	log.Printf("ceiling: starting %d poller(s), %s mode", o.concurrency, o.mode)
	before, err := sampleCPU(coordinators)
	if err != nil {
		return nil, err
	}
	samples, start, wall, runErr := runPollers(pollers)
	after, cpuErr := sampleCPU(coordinators)
	if runErr != nil {
		return nil, stoppedEarly(len(samples), len(ids), wall, runErr)
	}
	if cpuErr != nil {
		return nil, cpuErr
	}
	if len(samples) != len(ids) {
		return nil, fmt.Errorf("the queue ran empty after %d of %d jobs", len(samples), len(ids))
	}

	for _, n := range nodes {
		// If the wait times out, checkJobs says which jobs are wrong.
		waitErr := n.waitForCount(countCompleted, len(ids), catchUpTimeout)
		rows, err := n.jobs()
		if err != nil {
			return nil, err
		}
		if err := checkJobs(ids, rows); err != nil {
			return nil, fmt.Errorf("%s: %w", n.path, err)
		}
		if waitErr != nil {
			return nil, waitErr
		}
	}
	if o.mode == modeFull {
		applied, err := effects.ReadApplied(o.effectsDir)
		if err != nil {
			return nil, err
		}
		if err := checkEffects(ids, applied); err != nil {
			return nil, err
		}
	}

	if err := checkWall(wall, o); err != nil {
		return nil, err
	}
	return newResult(o.mode, len(nodes), o.concurrency, samples, start, wall, submitTook, cpuUsage(before, after)), nil
}

// stoppedEarly says how far a failed run got. The summary reads this text from
// the output of a run that timed out: see stoppedAfter.
func stoppedEarly(done, jobs int, wall time.Duration, err error) error {
	return fmt.Errorf("after %d of %d jobs and %s: %w", done, jobs, wall.Round(time.Millisecond), err)
}

func checkWall(wall time.Duration, o options) error {
	if wall < o.minWall {
		return fmt.Errorf("the timed part took %s, less than --min-wall %s; use more than %d jobs",
			wall.Round(time.Millisecond), o.minWall, o.jobs)
	}
	return nil
}

// submitAll submits n jobs and returns their ids. One client is shared, as in
// the load test; nothing here is timed.
func submitAll(addrs []string, n int) ([]string, error) {
	c, err := client.New(addrs)
	if err != nil {
		return nil, err
	}
	defer c.Close()

	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)

	ids := make([]string, n)
	next := make(chan int)
	var wg sync.WaitGroup
	for range min(submitConcurrency, n) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range next {
				callCtx, done := context.WithTimeout(ctx, submitTimeout)
				id, _, err := c.Submit(callCtx, []byte(fmt.Sprintf("ceiling-job-%d", i)), 0)
				done()
				if err != nil {
					cancel(fmt.Errorf("submit job %d: %w", i, err)) // the first one wins
					continue
				}
				ids[i] = id
			}
		}()
	}
	for i := 0; i < n && ctx.Err() == nil; i++ {
		next <- i
	}
	close(next)
	wg.Wait()
	return ids, context.Cause(ctx)
}

func splitCSV(s string) []string {
	var out []string
	for _, part := range strings.Split(s, ",") {
		if part = strings.TrimSpace(part); part != "" {
			out = append(out, part)
		}
	}
	return out
}
