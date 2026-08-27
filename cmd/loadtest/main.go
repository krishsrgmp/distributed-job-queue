// Command loadtest is a baseline load-testing client for the job queue.
//
// It submits a batch of jobs to a running coordinator via the SubmitJob RPC,
// then watches jobs.db (read-only) until every submitted job reaches a terminal
// status, and reports wall-clock time, throughput, and latency percentiles.
//
// It does NOT start the coordinator or workers — bring those up first, e.g.:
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
	"sync"
	"time"

	_ "modernc.org/sqlite" // register "sqlite" driver

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pb "job-queue/proto"
)

func main() {
	var (
		numJobs    = flag.Int("jobs", 500, "number of jobs to submit")
		addr       = flag.String("addr", "localhost:50051", "coordinator gRPC address")
		dbPath     = flag.String("db", "jobs.db", "path to the coordinator's SQLite database (read-only)")
		timeout    = flag.Duration("timeout", 60*time.Second, "give up waiting for completion after this long")
		submitConc = flag.Int("submit-concurrency", 32, "max concurrent SubmitJob RPCs")
		pollEvery  = flag.Duration("poll-interval", 200*time.Millisecond, "how often to scan the database for completions")
	)
	flag.Parse()

	if *numJobs <= 0 {
		log.Fatalf("loadtest: --jobs must be > 0")
	}

	// ── Connect to the coordinator ───────────────────────────────────────────
	conn, err := grpc.NewClient(*addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("loadtest: dial coordinator at %s: %v", *addr, err)
	}
	defer conn.Close()
	client := pb.NewJobQueueClient(conn)

	// ── Open jobs.db read-only ───────────────────────────────────────────────
	dsn := fmt.Sprintf("file:%s?mode=ro&_pragma=busy_timeout(5000)", *dbPath)
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		log.Fatalf("loadtest: open %s: %v", *dbPath, err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	if err := db.Ping(); err != nil {
		log.Fatalf("loadtest: cannot read %s: %v", *dbPath, err)
	}

	log.Printf("loadtest: submitting %d jobs to %s ...", *numJobs, *addr)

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

			resp, err := client.SubmitJob(ctx, &pb.SubmitJobRequest{
				Payload: []byte(fmt.Sprintf("loadtest-job-%d", i)),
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
			submitted[resp.Id] = now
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
		newlyDone, err := scanTerminal(db, submitted, completed, now)
		if err != nil {
			log.Printf("loadtest: db scan error (continuing): %v", err)
		}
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

// scanTerminal queries jobs.db for every job currently in a terminal status
// and records a completion timestamp (now) for any submitted job we haven't
// already marked done. Returns the count of newly-completed jobs.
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
