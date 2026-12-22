package main

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"job-queue/internal/effects"
	pb "job-queue/proto"
)

// t0 is when every test log starts. Times below are seconds after it.
var t0 = time.Date(2026, 12, 21, 10, 0, 0, 0, time.Local)

func at(sec float64) time.Time { return t0.Add(time.Duration(sec * float64(time.Second))) }

// rescueRun is a finished run, written out as the log files check 5 reads.
type rescueRun struct {
	t    *testing.T
	h    *harness
	rows []row
}

func newRescueRun(t *testing.T) *rescueRun {
	t.Helper()
	root := t.TempDir()
	if err := os.Mkdir(filepath.Join(root, "logs"), 0o755); err != nil {
		t.Fatal(err)
	}
	h := &harness{root: root, start: t0, cl: &cluster{}, workerIDs: map[*proc]string{}, sig: newSignaler(t.Logf)}
	for _, node := range nodeIDs {
		h.cl.coords = append(h.cl.coords, newCoordinatorProc(root, node))
	}
	for i := 1; i <= 3; i++ {
		w := newWorkerProc(root, i)
		h.cl.workers = append(h.cl.workers, w)
		h.workerIDs[w] = fmt.Sprintf("0000000%d", i)
	}
	r := &rescueRun{t: t, h: h}
	r.coord(1, 0, "became leader — reset heartbeats for 0 running job(s), workers have 10s to check in")
	return r
}

func (r *rescueRun) worker(n int) *proc { return r.h.cl.workers[n-1] }

// w and coord append one line to a worker's or a coordinator's log.
func (r *rescueRun) w(n int, sec float64, format string, args ...any) {
	r.t.Helper()
	appendLine(r.t, r.worker(n).log, fmt.Sprintf("[0000000%d] %s worker: %s", n,
		at(sec).Format("2006/01/02 15:04:05"), fmt.Sprintf(format, args...)))
}

func (r *rescueRun) coord(n int, sec float64, format string, args ...any) {
	r.t.Helper()
	appendLine(r.t, r.h.cl.coords[n-1].log, fmt.Sprintf("%s coordinator: %s",
		at(sec).Format("2006/01/02 15:04:05"), fmt.Sprintf(format, args...)))
}

func (r *rescueRun) dispatch(node int, sec float64, job string, attempt int) {
	r.coord(node, sec, `dispatched job id=%s payload="attempt=9 x" attempt=%d`, job, attempt)
}

func (r *rescueRun) receive(n int, sec float64, job string, attempt int) {
	r.w(n, sec, `received job id=%s payload="attempt=9 x" retries=0 attempt=%d`, job, attempt)
	r.w(n, sec, "executing job id=%s attempt=%d (simulated work for 2s)", job, attempt)
}

func (r *rescueRun) finish(n int, sec float64, job string) {
	r.w(n, sec, "job id=%s completed successfully", job)
}

func (r *rescueRun) ack(n int, sec float64, job string, attempt int) {
	r.finish(n, sec, job)
	r.w(n, sec, "coordinator acknowledged completion id=%s attempt=%d", job, attempt)
}

func (r *rescueRun) requeue(node int, sec float64, jobs ...string) {
	r.coord(node, sec, "requeued %d job(s) with no heartbeat for 10s+: %v", len(jobs), jobs)
}

func (r *rescueRun) elect(node int, sec float64) {
	r.coord(node, sec, "became leader — reset heartbeats for 1 running job(s), workers have 10s to check in")
}

func (r *rescueRun) kill(n int, sec float64) { r.worker(n).killedAt = at(sec) }

// pause records a SIGSTOP of a worker, as of its log so far.
func (r *rescueRun) pause(n int, sec float64) {
	w := r.worker(n)
	r.h.sig.pauses = append(r.h.sig.pauses, pause{p: w, at: at(sec), lines: len(readLines(w.log))})
}

// outage records the start of one, as of the coordinator logs so far.
func (r *rescueRun) outage(sec float64) {
	r.h.startOutage("test")
	r.h.outages[len(r.h.outages)-1].from = at(sec)
}

func (r *rescueRun) completed(job string, attempt, rescues int32) {
	r.rows = append(r.rows, row{ID: job, Status: pb.JobStatus_COMPLETED, Attempt: attempt, Rescues: rescues})
}

func (r *rescueRun) capped(job string) {
	r.rows = append(r.rows, row{ID: job, Status: pb.JobStatus_PERMANENTLY_FAILED, Attempt: 3, Rescues: 3})
}

func (r *rescueRun) check() result { return r.h.checkRescues(&state{ref: r.rows}) }

func TestCheckRescues(t *testing.T) {
	const pass, fail = true, false
	for _, tc := range []struct {
		name string
		run  func(r *rescueRun)
		pass bool
		want string // must appear in the evidence
	}{
		{"nothing rescued", func(r *rescueRun) {
			r.dispatch(1, 1, "j", 1)
			r.receive(1, 1, "j", 1)
			r.ack(1, 3, "j", 1)
			r.completed("j", 1, 0)
		}, pass, "0 rescued attempt(s)"},

		{"a reported failure is not a rescue", func(r *rescueRun) {
			r.receive(1, 1, "j", 1)
			r.w(1, 2, "coordinator acknowledged failure id=j attempt=1")
			r.receive(1, 5, "j", 2)
			r.ack(1, 7, "j", 2)
			r.rows = append(r.rows, row{ID: "j", Status: pb.JobStatus_COMPLETED, Attempt: 2, RetryCount: 1})
		}, pass, "0 rescued attempt(s)"},

		{"no cause", func(r *rescueRun) {
			r.dispatch(1, 1, "j", 1)
			r.receive(1, 1, "j", 1)
			r.requeue(1, 13, "j")
			r.receive(2, 14, "j", 2)
			r.ack(2, 16, "j", 2)
			r.completed("j", 2, 1)
		}, fail, "requeued 1 job(s) with no heartbeat for 10s+: [j]"}, // the job's own log lines

		// ── Worker killed holding it ──
		{"killed mid-job", func(r *rescueRun) {
			r.dispatch(1, 1, "j", 1)
			r.receive(1, 1, "j", 1)
			r.kill(1, 2)
			r.completed("j", 2, 1)
		}, pass, "worker killed holding it (worker-1"},
		{"killed between finishing and reporting", func(r *rescueRun) {
			r.receive(1, 1, "j", 1)
			r.finish(1, 3, "j") // logged before the coordinator hears of it
			r.kill(1, 3)
			r.completed("j", 2, 1)
		}, pass, "worker killed holding it"},
		{"killed after the lease was already over", func(r *rescueRun) {
			r.receive(1, 1, "j", 1)
			r.finish(1, 15, "j")
			r.w(1, 15, "job id=j attempt=1 was already resolved by the cluster: stale")
			r.kill(1, 15)
			r.completed("j", 2, 1)
		}, fail, "attempt 1 was rescued with no known cause"},
		{"killed after giving up on the report", func(r *rescueRun) {
			r.receive(1, 1, "j", 1)
			r.finish(1, 3, "j")
			r.w(1, 20, "CompleteJob error for id=j attempt=1: gave up")
			r.kill(1, 20)
			r.completed("j", 2, 1)
		}, fail, "no known cause"},
		{"killed holding a later job", func(r *rescueRun) {
			r.receive(1, 1, "j", 1)
			r.receive(1, 5, "k", 1)
			r.kill(1, 6)
			r.completed("j", 2, 1)
			r.completed("k", 2, 1)
		}, fail, "job j: attempt 1 was rescued with no known cause"},

		// ── Worker killed mid-poll ──
		{"killed mid-poll", func(r *rescueRun) {
			r.dispatch(1, 1, "j", 1)
			r.kill(1, 1.4)
			r.completed("j", 2, 1)
		}, pass, "worker killed mid-poll (worker-1"},
		{"dispatched too long after the kill", func(r *rescueRun) {
			r.dispatch(1, 5, "j", 1)
			r.kill(1, 2)
			r.completed("j", 2, 1)
		}, fail, "no known cause"},
		{"the killed worker was holding another job", func(r *rescueRun) {
			r.receive(1, 1, "k", 1)
			r.dispatch(1, 2, "j", 1)
			r.kill(1, 2)
			r.completed("j", 2, 1)
			r.completed("k", 2, 1)
		}, fail, "job j: attempt 1 was rescued with no known cause"},
		{"one kill claimed by two rescues", func(r *rescueRun) {
			r.dispatch(1, 1, "j", 1)
			r.dispatch(1, 1, "k", 1)
			r.kill(1, 1.5)
			r.completed("j", 2, 1)
			r.completed("k", 2, 1)
		}, fail, "job k: attempt 1 was rescued with no known cause"},
		{"two kills with overlapping windows", func(r *rescueRun) {
			// j (at 5) fits both kills, k (at 3) only the first.
			r.dispatch(1, 3, "k", 1)
			r.dispatch(1, 5, "j", 1)
			r.kill(1, 4)
			r.kill(2, 6)
			r.completed("j", 2, 1)
			r.completed("k", 2, 1)
		}, pass, "2 worker killed mid-poll"},
		{"an earlier kill is used up first", func(r *rescueRun) {
			// j (at 4) fits both kills, k (at 7) only the later one, which is
			// also the first in worker order.
			r.dispatch(1, 4, "j", 1)
			r.dispatch(1, 7, "k", 1)
			r.kill(1, 6)
			r.kill(2, 3)
			r.completed("j", 2, 1)
			r.completed("k", 2, 1)
		}, pass, "2 worker killed mid-poll"},

		// ── Worker paused holding it ──
		{"paused, then reported late", func(r *rescueRun) {
			r.receive(1, 1, "j", 1)
			r.pause(1, 2)
			r.finish(1, 18, "j")
			r.w(1, 18, "job id=j attempt=1 was already resolved by the cluster: stale")
			r.completed("j", 2, 1)
		}, pass, "worker paused holding it (worker-1"},
		{"paused holding a different job", func(r *rescueRun) {
			r.receive(1, 1, "j", 1)
			r.ack(1, 3, "j", 1)
			r.receive(1, 4, "k", 1)
			r.pause(1, 5)
			r.completed("j", 2, 1)
			r.completed("k", 2, 1)
		}, fail, "job j: attempt 1 was rescued with no known cause"},

		// ── Poll reply lost in an outage ──
		{"dispatched just before the leader died", func(r *rescueRun) {
			r.dispatch(1, 5, "j", 1)
			r.outage(5.5)
			r.elect(2, 8)
			r.requeue(2, 20, "j")
			r.completed("j", 2, 1)
		}, pass, "poll reply lost in an outage (outage: test)"},
		{"dispatched well before the outage", func(r *rescueRun) {
			r.dispatch(1, 2, "j", 1)
			r.outage(5.5)
			r.elect(2, 8)
			r.completed("j", 2, 1)
		}, fail, "no known cause"},
		{"dispatched after the outage ended", func(r *rescueRun) {
			r.outage(5.5)
			r.elect(2, 8)
			r.dispatch(2, 9, "j", 1)
			r.completed("j", 2, 1)
		}, fail, "no known cause"},
		{"an election in the same second as the next kill does not end that outage", func(r *rescueRun) {
			r.outage(5)
			r.elect(2, 8)
			r.outage(8.4) // node2 dies in the second it was elected in
			r.dispatch(3, 10, "j", 1)
			r.elect(3, 11)
			r.completed("j", 2, 1)
		}, pass, "poll reply lost in an outage"},
		{"dispatch never logged", func(r *rescueRun) {
			r.outage(5)
			r.elect(2, 8)
			r.requeue(2, 20, "j")
			r.dispatch(2, 21, "j", 2)
			r.completed("j", 2, 1)
		}, pass, "dispatch not logged, requeued by node2 12s after its election"},
		{"dispatch never logged, second election restarts the deadline", func(r *rescueRun) {
			r.outage(5)
			r.elect(2, 8)
			r.outage(14)
			r.elect(3, 17)
			r.requeue(3, 30, "j") // 22 s after the first election, 13 s after the second
			r.completed("j", 2, 1)
		}, pass, "requeued by node3 13s after its election"},
		{"dispatch never logged, requeued too soon after the latest election", func(r *rescueRun) {
			r.outage(5)
			r.elect(2, 8)
			r.outage(14)
			r.elect(2, 17)
			r.requeue(2, 22, "j") // 14 s after the first election, 5 s after the second
			r.completed("j", 2, 1)
		}, fail, "no known cause"},
		{"dispatch never logged, election with no outage behind it", func(r *rescueRun) {
			r.elect(2, 8)
			r.requeue(2, 20, "j")
			r.completed("j", 2, 1)
		}, fail, "no known cause"},
		{"dispatch never logged, latest election is not the one that ended the outage", func(r *rescueRun) {
			r.outage(2)
			r.elect(2, 5)
			r.elect(3, 20) // nothing the harness did
			r.requeue(3, 32, "j")
			r.completed("j", 2, 1)
		}, fail, "no known cause"},
		{"dispatch never logged, requeued too long after the election", func(r *rescueRun) {
			r.outage(5)
			r.elect(2, 8)
			r.requeue(2, 29, "j")
			r.completed("j", 2, 1)
		}, fail, "no known cause"},
		{"neither the dispatch nor the requeue logged", func(r *rescueRun) {
			r.outage(5)
			r.elect(2, 8)
			r.completed("j", 2, 1)
		}, fail, "no known cause"},
		{"dispatch never logged on a second attempt", func(r *rescueRun) {
			// Attempt 1 has its own cause and its own requeue, which must not be
			// taken for attempt 2's.
			r.dispatch(1, 1, "j", 1)
			r.receive(1, 1, "j", 1)
			r.kill(1, 2)
			r.requeue(1, 14, "j")
			r.outage(15)
			r.elect(2, 18)
			r.requeue(2, 31, "j")
			r.dispatch(2, 31, "j", 3)
			r.completed("j", 3, 2)
		}, pass, "requeued by node2 13s after its election"},

		// ── Report lost or late in an outage ──
		{"gave up reporting during an outage", func(r *rescueRun) {
			r.receive(1, 1, "j", 1)
			r.outage(5)
			r.finish(1, 6, "j")
			r.w(1, 23, "CompleteJob error for id=j attempt=1: gave up")
			r.elect(2, 40)
			r.completed("j", 2, 1)
		}, pass, "report lost or late in an outage (worker-1"},
		{"reported too late after an outage", func(r *rescueRun) {
			r.receive(1, 1, "j", 1)
			r.outage(5)
			r.finish(1, 6, "j")
			r.elect(2, 8)
			r.w(1, 25, "job id=j attempt=1 was already resolved by the cluster: stale")
			r.completed("j", 2, 1)
		}, pass, "report lost or late in an outage"},
		{"report refused with no outage", func(r *rescueRun) {
			r.receive(1, 1, "j", 1)
			r.finish(1, 20, "j")
			r.w(1, 20, "job id=j attempt=1 was already resolved by the cluster: stale")
			r.completed("j", 2, 1)
		}, fail, "no known cause"},
		{"report made long after the outage", func(r *rescueRun) {
			r.receive(1, 1, "j", 1)
			r.outage(2)
			r.elect(2, 5)
			r.finish(1, 20, "j")
			r.w(1, 20, "job id=j attempt=1 was already resolved by the cluster: stale")
			r.completed("j", 2, 1)
		}, fail, "no known cause"},

		// ── Counting ──
		{"two causes for one rescue", func(r *rescueRun) {
			r.dispatch(1, 5, "j", 1)
			r.kill(1, 5)
			r.outage(5.5)
			r.elect(2, 8)
			r.completed("j", 2, 1)
		}, fail, "fits 2 causes, want exactly one"},
		{"completed with an attempt too many", func(r *rescueRun) {
			r.receive(1, 1, "j", 1)
			r.kill(1, 2)
			r.completed("j", 2, 0)
		}, fail, "COMPLETED on attempt 2, but retries + rescues + 1 = 1"},
		{"permanently failed with an attempt too many", func(r *rescueRun) {
			r.rows = append(r.rows, row{ID: "j", Status: pb.JobStatus_PERMANENTLY_FAILED, Attempt: 4, Rescues: 3})
		}, fail, "PERMANENTLY_FAILED on attempt 4, but retries + rescues = 3"},
		{"a retry nobody reported", func(r *rescueRun) {
			// The arithmetic holds, but attempt 1 was not reported failed.
			r.rows = append(r.rows, row{ID: "j", Status: pb.JobStatus_COMPLETED, Attempt: 2, RetryCount: 1})
		}, fail, "1 attempt(s) neither completed nor were reported failed, but the row counts 0 rescue(s)"},

		// ── The rescue cap ──
		{"capped by kills and pauses", func(r *rescueRun) {
			r.receive(1, 1, "j", 1)
			r.kill(1, 2)
			r.receive(2, 15, "j", 2)
			r.pause(2, 16)
			r.dispatch(1, 30, "j", 3)
			r.kill(3, 30)
			r.capped("j")
		}, pass, "capped by the harness"},
		{"capped, one rescue due to an outage", func(r *rescueRun) {
			r.receive(1, 1, "j", 1)
			r.kill(1, 2)
			r.receive(2, 15, "j", 2)
			r.pause(2, 16)
			r.dispatch(1, 30, "j", 3)
			r.outage(30.5)
			r.capped("j")
		}, fail, "lost to the rescue cap"},
		{"failed permanently by its own failures", func(r *rescueRun) {
			for a := 1; a <= 4; a++ {
				r.coord(1, float64(a), `failed job id=j attempt=%d reason="x"`, a)
			}
			r.rows = append(r.rows, row{ID: "j", Status: pb.JobStatus_PERMANENTLY_FAILED, Attempt: 4, RetryCount: 4})
		}, pass, "0 rescued attempt(s)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRescueRun(t)
			tc.run(r)
			res := r.check()
			text := strings.Join(res.evidence, "\n")
			if res.pass != tc.pass {
				t.Errorf("pass = %t, want %t", res.pass, tc.pass)
			}
			if !strings.Contains(text, tc.want) {
				t.Errorf("evidence lacks %q", tc.want)
			}
			if t.Failed() {
				t.Logf("evidence:\n%s", text)
			}
		})
	}
}

// Stopping a worker records what it held, without the scenario's help.
func TestPauseIsRecorded(t *testing.T) {
	h := spawnHarness(t)
	w := mustStartWorker(t, h)
	appendLine(t, w.log, `[abcdef01] 2026/12/21 10:00:00 worker: received job id=j payload="p" retries=0 attempt=2`)
	if err := h.sig.send(w, syscall.SIGSTOP); err != nil {
		t.Fatal(err)
	}
	if err := h.sig.send(w, syscall.SIGCONT); err != nil {
		t.Fatal(err)
	}
	ev := h.rescueEvidence()
	if p, ok := ev.paused[lease{"j", 2}]; !ok || p.p != w || len(ev.paused) != 1 {
		t.Fatalf("paused = %v, want j attempt 2 on %s", ev.paused, w)
	}
}

// Every scenario's defaults come from the table, and a flag given explicitly
// always wins, even when it repeats another scenario's default.
func TestScenarioDefaults(t *testing.T) {
	for name := range scenarios {
		o, err := parseFlags([]string{"--scenario", name})
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if got := (size{o.jobs, o.workers, o.workMin, o.workMax, o.deadline}); got != scenarioSizes[name] || got.jobs == 0 {
			t.Errorf("%s defaults to %+v, want %+v", name, got, scenarioSizes[name])
		}
	}

	o, err := parseFlags([]string{"--scenario", "poison", "--jobs", "7", "--workers", "5",
		"--work-min", "0s", "--work-max", "2s", "--deadline", "3m"})
	want := size{7, 5, 0, 2 * time.Second, 3 * time.Minute}
	if got := (size{o.jobs, o.workers, o.workMin, o.workMax, o.deadline}); err != nil || got != want {
		t.Fatalf("explicit flags gave %+v (%v), want %+v", got, err, want)
	}

	// A size without a scenario behind it would run no fault and pass.
	for name := range scenarioSizes {
		if !scenarios[name] {
			t.Errorf("%s has a size but cannot be run", name)
		}
	}
	if _, err := parseFlags([]string{"--scenario", "no-such"}); err == nil {
		t.Fatal("an unknown scenario was accepted")
	}
}

// A large run's table keeps every unusual row and counts the rest.
func TestJobTableFiltersLargeRuns(t *testing.T) {
	w := &proc{role: "worker-1"}
	build := func(n int) (*harness, *state) {
		h := &harness{cl: &cluster{workers: []*proc{w}}, workerIDs: map[*proc]string{w: "aaaaaaaa"}}
		st := &state{refNode: "node1"}
		for i := 0; i < n; i++ {
			id := fmt.Sprintf("job-%04d", i)
			h.submitted = append(h.submitted, id)
			st.ref = append(st.ref, row{ID: id, Status: pb.JobStatus_COMPLETED, Attempt: 1})
			st.acks = append(st.acks, ack{jobID: id, attempt: 1, worker: w})
			st.applied = append(st.applied, effects.Applied{JobID: id, ExecutionID: id, WorkerID: "aaaaaaaa", Attempt: 1})
			st.records = append(st.records, effects.Record{JobID: id, ExecutionID: id, WorkerID: "aaaaaaaa", Outcome: effects.OutcomeSuccess})
		}
		return h, st
	}

	h, st := build(50)
	if lines := h.jobTable(st); len(lines) != 2+50 {
		t.Fatalf("50 jobs printed %d lines, want every row and 2 of heading", len(lines))
	}

	h, st = build(60)
	st.ref[0].Status = pb.JobStatus_PERMANENTLY_FAILED
	st.ref[1].Attempt = 2
	st.ref[2].RetryCount = 1
	st.ref[3].Rescues = 1
	st.acks = append(st.acks, ack{jobID: "job-0004", attempt: 1, worker: w})
	st.applied = append(st.applied, st.applied[5])
	st.records = append(st.records, st.records[6])
	st.ref = append(st.ref[:7], st.ref[8:]...) // job-0007 has no row
	st.acks = append(st.acks[:8], st.acks[9:]...)
	st.applied = append(st.applied[:9], st.applied[10:]...)
	st.records = append(st.records[:10], st.records[11:]...)

	lines := h.jobTable(st)
	if len(lines) != 2+11+1 {
		t.Fatalf("printed %d lines, want 11 unusual rows, 2 of heading and the count:\n%s", len(lines), strings.Join(lines, "\n"))
	}
	for i := 0; i < 11; i++ {
		if want := fmt.Sprintf("  job-%04d", i); !strings.HasPrefix(lines[2+i], want) {
			t.Errorf("row %d is %q, want %s", i, lines[2+i], want)
		}
	}
	if !strings.Contains(lines[len(lines)-1], "49 of 60 jobs omitted") {
		t.Errorf("last line %q does not count the omitted rows", lines[len(lines)-1])
	}
}
