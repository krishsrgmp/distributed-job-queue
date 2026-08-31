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

			var id string
			err := c.Call(ctx, "SubmitJob", func(ctx context.Context, cl pb.JobQueueClient) error {
				resp, err := cl.SubmitJob(ctx, &pb.SubmitJobRequest{
					Payload: []byte(fmt.Sprintf("loadtest-job-%d", i)),
				})
				if err != nil {
					return err
				}
				id = resp.Id
				return nil
			})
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
	// A job is "done" once jobs.db reports it in a terminal status:
	// COMPLETED (2), FAILED (3), or PERMANENTLY_FAILED (4). FAILED is treated
	// as terminal here per this tool's definition, even though the queue's
	// retry logic normally moves a transiently-failed job back to PENDING.
	completed := make(map[string]time.Time, len(submitted))

	ticker := time.NewTicker(*pollEvery)
	defer ticker.Stop()
	deadline := start.Add(*timeout)
	timedOut := false

	for len(completed) < len(submitted) {
		<-ticker.C

		now := time.Now()
		newlyDone := scanTerminalAll(dbs, submitted, completed, now)
		if newlyDone > 0 {
			log.Printf("loadtest: %d/%d done", len(completed), len(submitted))
		}

		if !now.Before(deadline) {
			timedOut = true
			break
		}
	}

	var lastCompletion time.Time
	for _, t := range completed {
		if t.After(lastCompletion) {
			lastCompletion = t
		}
	}

	// ── Report ───────────────────────────────────────────────────────────────
	end := lastCompletion
	if timedOut || end.IsZero() {
		end = time.Now()
	}
	wall := end.Sub(start)

	latencies := make([]float64, 0, len(completed))
	for id, done := range completed {
		latencies = append(latencies, float64(done.Sub(submitted[id]).Microseconds())/1000.0)
	}
	sort.Float64s(latencies)

	var throughput float64
	if wall > 0 {
		throughput = float64(len(completed)) / wall.Seconds()
	}

	fmt.Println()
	fmt.Println("──────────── load test results ────────────")
	fmt.Printf("jobs submitted      : %d\n", len(submitted))
	fmt.Printf("jobs completed      : %d\n", len(completed))
	if timedOut {
		fmt.Printf("status              : TIMED OUT after %s (%d still unfinished)\n",
			timeout.Round(time.Millisecond), len(submitted)-len(completed))
	} else {
		fmt.Printf("status              : all jobs reached a terminal state\n")
	}
	fmt.Printf("wall-clock time     : %s\n", wall.Round(time.Millisecond))
	fmt.Printf("throughput          : %.1f jobs/sec\n", throughput)
	if len(latencies) > 0 {
		fmt.Printf("latency p50         : %.0f ms\n", percentile(latencies, 0.50))
		fmt.Printf("latency p95         : %.0f ms\n", percentile(latencies, 0.95))
		fmt.Printf("latency p99         : %.0f ms\n", percentile(latencies, 0.99))
		fmt.Printf("latency min / max   : %.0f ms / %.0f ms\n", latencies[0], latencies[len(latencies)-1])
	}
	fmt.Println("───────────────────────────────────────────")

	if timedOut {
		os.Exit(1)
	}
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
func scanTerminalAll(dbs []*sql.DB, submitted, completed map[string]time.Time, now time.Time) int {
	n := 0
	for _, db := range dbs {
		got, err := scanTerminal(db, submitted, completed, now)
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

// scanTerminal queries one database for every job currently in a terminal
// status and records a completion timestamp (now) for any submitted job we
// haven't already marked done. Returns the count of newly-completed jobs.
func scanTerminal(db *sql.DB, submitted, completed map[string]time.Time, now time.Time) (int, error) {
	const q = `SELECT id FROM jobs WHERE status IN (?, ?, ?)`
	rows, err := db.Query(q,
		int32(pb.JobStatus_COMPLETED),
		int32(pb.JobStatus_FAILED),
		int32(pb.JobStatus_PERMANENTLY_FAILED),
	)
	if err != nil {
		return 0, err
	}
	defer rows.Close()

	n := 0
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return n, err
		}
		if _, ours := submitted[id]; !ours {
			continue
		}
		if _, seen := completed[id]; seen {
			continue
		}
		completed[id] = now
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
