// Command loadtest is a baseline load-testing client for the job queue.
//
// It submits a batch of jobs through the coordinator cluster, then watches the
// nodes' SQLite mirrors (read-only) until every submitted job reaches a
// terminal status, and reports wall-clock time, throughput, and latency
// percentiles.
//
// It does NOT start the coordinators or workers — bring those up first, e.g.:
//
//	./start-system.sh 4
//
// then run this tool.
package main

import (
	"context"
	"database/sql"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"sort"
	"strings"
	"sync"
	"time"

	_ "modernc.org/sqlite" // register "sqlite" driver

	"job-queue/internal/client"
	pb "job-queue/proto"
)

// defaultCoordinators / defaultDBs mirror start-system.sh's 3-node topology, so
// this tool works with no flags against a cluster brought up the normal way.
const (
	defaultCoordinators = "127.0.0.1:50051,127.0.0.1:50052,127.0.0.1:50053"
	defaultDBs          = "data/node1/jobs.db,data/node2/jobs.db,data/node3/jobs.db"
)

func main() {
	var (
		numJobs      = flag.Int("jobs", 500, "number of jobs to submit")
		coordinators = flag.String("coordinators", defaultCoordinators,
			"comma-separated coordinator gRPC addresses; any one is enough to find the leader")
		dbPaths = flag.String("db", defaultDBs,
			"comma-separated SQLite files to watch (read-only) for completions — one per node. "+
				"A single path also works. Watching every node, not just the leader, means the tool "+
				"keeps reading correct state through a failover instead of stalling on a node that died.")
		timeout    = flag.Duration("timeout", 60*time.Second, "give up waiting for completion after this long")
		submitConc = flag.Int("submit-concurrency", 32, "max concurrent SubmitJob RPCs")
		pollEvery  = flag.Duration("poll-interval", 200*time.Millisecond, "how often to scan the databases for completions")
	)
	flag.Parse()

	if *numJobs <= 0 {
		log.Fatalf("loadtest: --jobs must be > 0")
	}

	// ── Connect to the cluster ────────────────────────────────────────────────
	// client.Client follows NotLeader redirects on its own, so submissions
	// succeed whichever node they happen to land on first, and survive a
	// leader change mid-run.
	addrs := splitCSV(*coordinators)
	c, err := client.New(addrs)
	if err != nil {
		log.Fatalf("loadtest: %v", err)
	}
	defer c.Close()

	// ── Open every node's database read-only ─────────────────────────────────
	dbs := openDBs(*dbPaths)
	defer closeDBs(dbs)

	log.Printf("loadtest: submitting %d jobs via %s ...", *numJobs, strings.Join(addrs, ", "))

	// ── Submit phase ─────────────────────────────────────────────────────────
	var (
		mu        sync.Mutex
		submitted = make(map[string]time.Time, *numJobs) // job id -> submit time
		failures  int
	)

	start := time.Now()
	sem := make(chan struct{}, *submitConc)
	var wg sync.WaitGroup
	for i := 0; i < *numJobs; i++ {
		wg.Add(1)
		sem <- struct{}{}
		go func(i int) {
			defer wg.Done()
			defer func() { <-sem }()

			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()

			// Submit generates this job's idempotency key once, so its
			// internal retries cannot create a duplicate job.
			id, _, err := c.Submit(ctx, []byte(fmt.Sprintf("loadtest-job-%d", i)), 0)
			now := time.Now()
			if err != nil {
				mu.Lock()
				failures++
				mu.Unlock()
				log.Printf("loadtest: SubmitJob %d failed: %v", i, err)
				return
			}
			mu.Lock()
			submitted[id] = now
			mu.Unlock()
		}(i)
	}
	wg.Wait()
	submitDone := time.Now()

	if len(submitted) == 0 {
		log.Fatalf("loadtest: no jobs were accepted (%d failures) — is the coordinator running?", failures)
	}
	log.Printf("loadtest: submitted %d/%d jobs in %s (%d failures)",
		len(submitted), *numJobs, submitDone.Sub(start).Round(time.Millisecond), failures)

	// ── Watch phase ──────────────────────────────────────────────────────────
	// A job is done once a database reports it in a terminal status; see
	// scanTerminal for which those are.
	finished := make(map[string]outcome, len(submitted))

	ticker := time.NewTicker(*pollEvery)
	defer ticker.Stop()
	deadline := start.Add(*timeout)
	timedOut := false

	for len(finished) < len(submitted) {
		<-ticker.C

		now := time.Now()
		newlyDone := scanTerminalAll(dbs, submitted, finished, now)
		if newlyDone > 0 {
			log.Printf("loadtest: %d/%d done", len(finished), len(submitted))
		}

		if !now.Before(deadline) {
			timedOut = true
			break
		}
	}

	r := summarize(start, time.Now(), submitted, finished, timedOut)
	r.timeout = *timeout
	r.print(os.Stdout)

	if timedOut {
		os.Exit(1)
	}
}

// outcome is how and when a job was first seen to have finished.
type outcome struct {
	status pb.JobStatus // COMPLETED or PERMANENTLY_FAILED
	at     time.Time
}

// report is the run's results. Throughput and latency cover every job that
// finished, COMPLETED and PERMANENTLY_FAILED alike: both used worker time, and
// every earlier result was measured that way.
type report struct {
	submitted         int
	completed         int
	permanentlyFailed int
	timedOut          bool
	timeout           time.Duration
	wall              time.Duration
	throughput        float64   // finished jobs per second
	latencies         []float64 // ms from submit to finish, sorted
}

func (r report) finished() int { return r.completed + r.permanentlyFailed }

// summarize computes the report. The wall-clock time ends when the last job
// finished, or at now if the run timed out.
func summarize(start, now time.Time, submitted map[string]time.Time, finished map[string]outcome, timedOut bool) report {
	r := report{submitted: len(submitted), timedOut: timedOut}

	var end time.Time
	for id, o := range finished {
		if o.status == pb.JobStatus_COMPLETED {
			r.completed++
		} else {
			r.permanentlyFailed++
		}
		if o.at.After(end) {
			end = o.at
		}
		r.latencies = append(r.latencies, float64(o.at.Sub(submitted[id]).Microseconds())/1000.0)
	}
	sort.Float64s(r.latencies)

	if timedOut || end.IsZero() {
		end = now
	}
	r.wall = end.Sub(start)
	if r.wall > 0 {
		r.throughput = float64(r.finished()) / r.wall.Seconds()
	}
	return r
}

func (r report) print(w io.Writer) {
	fmt.Fprintln(w)
	fmt.Fprintln(w, "──────────── load test results ────────────")
	fmt.Fprintf(w, "jobs submitted      : %d\n", r.submitted)
	fmt.Fprintf(w, "COMPLETED           : %d\n", r.completed)
	fmt.Fprintf(w, "PERMANENTLY_FAILED  : %d\n", r.permanentlyFailed)
	if r.timedOut {
		fmt.Fprintf(w, "status              : TIMED OUT after %s (%d still unfinished)\n",
			r.timeout.Round(time.Millisecond), r.submitted-r.finished())
	} else {
		fmt.Fprintf(w, "status              : all jobs reached a terminal state\n")
	}
	fmt.Fprintf(w, "wall-clock time     : %s\n", r.wall.Round(time.Millisecond))
	fmt.Fprintln(w, "throughput and latency include COMPLETED and PERMANENTLY_FAILED jobs:")
	fmt.Fprintf(w, "throughput          : %.1f jobs/sec\n", r.throughput)
	if n := len(r.latencies); n > 0 {
		fmt.Fprintf(w, "latency p50         : %.0f ms\n", percentile(r.latencies, 0.50))
		fmt.Fprintf(w, "latency p95         : %.0f ms\n", percentile(r.latencies, 0.95))
		fmt.Fprintf(w, "latency p99         : %.0f ms\n", percentile(r.latencies, 0.99))
		fmt.Fprintf(w, "latency min / max   : %.0f ms / %.0f ms\n", r.latencies[0], r.latencies[n-1])
	}
	fmt.Fprintln(w, "───────────────────────────────────────────")
}

// openDBs opens every comma-separated path read-only. A path that cannot even
// be pinged yet (its coordinator hasn't started, or hasn't written the file)
// is kept in the list rather than dropped — sql.DB connects lazily, so it may
// start working on a later query once that node comes up. The whole run only
// fails if not a single database is reachable.
func openDBs(spec string) []*sql.DB {
	paths := splitCSV(spec)
	if len(paths) == 0 {
		log.Fatalf("loadtest: --db is empty")
	}

	dbs := make([]*sql.DB, 0, len(paths))
	reachable := 0
	for _, path := range paths {
		dsn := fmt.Sprintf("file:%s?mode=ro&_pragma=busy_timeout(5000)", path)
		db, err := sql.Open("sqlite", dsn)
		if err != nil {
			log.Fatalf("loadtest: open %s: %v", path, err)
		}
		db.SetMaxOpenConns(1)
		if err := db.Ping(); err != nil {
			log.Printf("loadtest: WARNING — %s is not reachable yet (%v); will keep retrying", path, err)
		} else {
			reachable++
		}
		dbs = append(dbs, db)
	}
	if reachable == 0 {
		log.Fatalf("loadtest: none of %d database(s) are reachable — is the cluster running?", len(paths))
	}
	return dbs
}

func closeDBs(dbs []*sql.DB) {
	for _, db := range dbs {
		db.Close()
	}
}

// scanTerminalAll scans every node's database and merges the results.
//
// Watching only one node's file breaks the moment that node stops being the
// leader — or dies outright, which is exactly what the failover test does to
// it. A dead node's file simply stops changing; it never reports a job as done
// that isn't, so unioning across every node's file is always safe and, so long
// as at least one node is alive and applying, always current.
func scanTerminalAll(dbs []*sql.DB, submitted map[string]time.Time, finished map[string]outcome, now time.Time) int {
	n := 0
	for _, db := range dbs {
		got, err := scanTerminal(db, submitted, finished, now)
		if err != nil {
			// Expected while a node is down or still starting; other nodes
			// cover for it. Not logged per-tick to avoid drowning the output
			// for the whole time one node is deliberately offline.
			continue
		}
		n += got
	}
	return n
}

// scanTerminal records the status of every submitted job that one database
// shows as finished and that we haven't already seen finish. It returns how many
// it added.
//
// Only COMPLETED and PERMANENTLY_FAILED are terminal. FAILED is not: the queue
// never stores it, and by its meaning such a job would still be retried. A job
// never leaves a terminal status, so the first one seen is the final one.
func scanTerminal(db *sql.DB, submitted map[string]time.Time, finished map[string]outcome, now time.Time) (int, error) {
	const q = `SELECT id, status FROM jobs WHERE status IN (?, ?)`
	rows, err := db.Query(q,
		int32(pb.JobStatus_COMPLETED),
		int32(pb.JobStatus_PERMANENTLY_FAILED),
	)
	if err != nil {
		return 0, err
	}
	defer rows.Close()

	n := 0
	for rows.Next() {
		var id string
		var status int32
		if err := rows.Scan(&id, &status); err != nil {
			return n, err
		}
		if _, ours := submitted[id]; !ours {
			continue
		}
		if _, seen := finished[id]; seen {
			continue
		}
		finished[id] = outcome{status: pb.JobStatus(status), at: now}
		n++
	}
	return n, rows.Err()
}

// splitCSV splits a comma-separated flag value, trimming whitespace and
// dropping empty entries.
func splitCSV(s string) []string {
	var out []string
	for _, part := range strings.Split(s, ",") {
		if part = strings.TrimSpace(part); part != "" {
			out = append(out, part)
		}
	}
	return out
}

// percentile returns the p-th percentile (p in (0,1]) of a sorted slice using
// the nearest-rank method.
func percentile(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(float64(len(sorted))*p+0.9999999) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}
