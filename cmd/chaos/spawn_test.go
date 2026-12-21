package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"job-queue/internal/store"
	pb "job-queue/proto"
)

// The spawn tests run real processes. Their "binaries" are links to this test
// binary, which acts as a stand-in when run under one of those names. It has to
// happen before the testing package sees the arguments.
func TestMain(m *testing.M) {
	switch filepath.Base(os.Args[0]) {
	case "worker", "coordinator":
		standIn()
		return
	}
	os.Exit(m.Run())
}

// standIn logs a worker id, its directory and its arguments, then waits to be
// killed. It gives up after a minute, so a failed test leaves nothing running.
func standIn() {
	if filepath.Base(os.Args[0]) == "worker" {
		if len(os.Args) > 1 && os.Args[1] == "--exit" {
			os.Exit(3)
		}
		fmt.Println("[abcdef01] 2026/12/21 10:00:00 worker: stand-in")
	}
	dir, _ := os.Getwd()
	fmt.Println("dir:", dir)
	fmt.Println("args:", strings.Join(os.Args[1:], " "))
	time.Sleep(time.Minute)
}

// spawnHarness returns a harness over a temporary root laid out like the
// repository, with an empty cluster and an empty .pids.
func spawnHarness(t *testing.T) *harness {
	t.Helper()
	// Resolved, because a child reports its directory with links resolved.
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	for _, dir := range []string{"bin", "logs", "data"} {
		if err := os.Mkdir(filepath.Join(root, dir), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	for _, bin := range []string{"worker", "coordinator"} {
		if err := os.Symlink(self, filepath.Join(root, "bin", bin)); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(root, ".pids"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	h := &harness{
		root: root, start: time.Now(), cl: &cluster{}, workerIDs: map[*proc]string{},
		opt: options{poll: 10 * time.Millisecond, workMin: time.Second, workMax: 3 * time.Second},
	}
	h.logf("test root %s", root)
	h.sig = newSignaler(t.Logf)
	return h
}

// killAtEnd kills p, by its exact PID, if the test has not already.
func killAtEnd(t *testing.T, h *harness, p *proc) {
	t.Helper()
	t.Cleanup(func() {
		if alive(p) {
			if _, err := h.kill(p); err != nil {
				t.Errorf("cleanup: %v", err)
			}
		}
	})
}

func mustStartWorker(t *testing.T, h *harness) *proc {
	t.Helper()
	w, err := h.startWorker(context.Background())
	if err != nil {
		t.Fatalf("startWorker: %v", err)
	}
	killAtEnd(t, h, w)
	return w
}

// startCoordinators launches a stand-in for every node, as originals.
func startCoordinators(t *testing.T, h *harness) {
	t.Helper()
	for _, node := range nodeIDs {
		c := newCoordinatorProc(h.root, node)
		if err := h.launch(c, c.role, coordinatorArgs(h.root, node), os.O_APPEND); err != nil {
			t.Fatalf("launch %s: %v", node, err)
		}
		killAtEnd(t, h, c)
		h.cl.coords = append(h.cl.coords, c)
	}
}

func pidsFile(t *testing.T, h *harness) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(h.root, ".pids"))
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func appendLine(t *testing.T, path, line string) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := fmt.Fprintln(f, line); err != nil {
		t.Fatal(err)
	}
}

// exists reports whether pid exists in any form. A zombie does.
func exists(pid int) bool { return !errors.Is(syscall.Kill(pid, 0), syscall.ESRCH) }

// A replacement is indistinguishable from a worker start-system.sh started:
// same arguments and directory, its own process group, a line in .pids, and the
// next worker-N log.
func TestStartWorker(t *testing.T) {
	h := spawnHarness(t)
	w1 := mustStartWorker(t, h)
	w2 := mustStartWorker(t, h)

	if want := fmt.Sprintf("worker %d\nworker %d\n", w1.pid, w2.pid); pidsFile(t, h) != want {
		t.Fatalf(".pids = %q, want %q", pidsFile(t, h), want)
	}
	if w2.role != "worker-2" || w2.log != filepath.Join(h.root, "logs", "worker-2.log") {
		t.Fatalf("second worker is %s logging to %s", w2.role, w2.log)
	}
	if len(h.cl.workers) != 2 || h.cl.workers[1] != w2 || h.workerIDs[w2] != "abcdef01" {
		t.Fatalf("worker 2 not registered: workers=%v id=%q", h.cl.workers, h.workerIDs[w2])
	}
	if err := checkArgs(w2, workerArgs(h.opt)); err != nil {
		t.Fatal(err)
	}
	ok, err := waitFor(context.Background(), h.opt.poll, 5*time.Second, func() bool {
		n, _ := findLine(w2.log, "dir: "+h.root)
		return n > 0
	})
	if err != nil || !ok {
		t.Fatalf("worker did not start in the repository root; log: %q", readLines(w2.log))
	}
	if pgid, err := syscall.Getpgid(w2.pid); err != nil || pgid != w2.pid {
		t.Fatalf("process group = %d (%v), want its own, %d", pgid, err, w2.pid)
	}

	// The k-th worker line still maps to worker-k.log after a reload.
	cl, err := loadPids(h.root)
	if err != nil || len(cl.workers) != 2 || cl.workers[1].pid != w2.pid || cl.workers[1].log != w2.log {
		t.Fatalf("reloaded .pids: %v, %v", cl, err)
	}
}

// kill leaves nothing behind, not even a zombie, and the process is never
// signalled again.
func TestKill(t *testing.T) {
	h := spawnHarness(t)
	w := mustStartWorker(t, h)

	before := time.Now()
	at, err := h.kill(w)
	if err != nil {
		t.Fatalf("kill: %v", err)
	}
	if at.Before(before) || at.After(time.Now()) || !w.killedAt.Equal(at) {
		t.Fatalf("kill returned %v, recorded %v; called at %v", at, w.killedAt, before)
	}
	if exists(w.pid) {
		t.Fatalf("pid %d still exists after kill (a zombie?)", w.pid)
	}
	if alive(w) {
		t.Fatal("killed worker counts as alive")
	}
	if len(h.cl.workers) != 1 {
		t.Fatal("killed worker left cl.workers, so its log would stop counting")
	}
	if _, err := h.kill(w); err == nil || !strings.Contains(err.Error(), "already dead") {
		t.Fatalf("second kill = %v, want a refusal", err)
	}
	if got := h.unexpectedExits(); len(got) != 0 {
		t.Fatalf("a deliberate kill was reported as unexpected: %v", got)
	}
}

// Death is recorded, not re-derived: a dead worker whose PID now belongs to
// another of our own processes must stay dead and must not be signalled.
func TestDeadProcStaysDeadWhenItsPIDIsReused(t *testing.T) {
	h := spawnHarness(t)
	w1 := mustStartWorker(t, h)
	if _, err := h.kill(w1); err != nil {
		t.Fatal(err)
	}
	w2 := mustStartWorker(t, h)
	w1.pid = w2.pid

	if alive(w1) {
		t.Fatal("dead worker came back to life with its PID")
	}
	if err := h.sig.send(w1, syscall.SIGSTOP); err == nil {
		t.Fatal("signalled a dead worker's reused PID")
	}
	if !alive(w2) {
		t.Fatal("the PID's new owner was harmed")
	}
}

// Killing a process the harness holds stopped leaves nothing to resume.
func TestKillAStoppedProcess(t *testing.T) {
	h := spawnHarness(t)
	w := mustStartWorker(t, h)
	if err := h.sig.send(w, syscall.SIGSTOP); err != nil {
		t.Fatal(err)
	}
	if _, err := h.kill(w); err != nil {
		t.Fatalf("kill: %v", err)
	}
	if err := h.sig.resumeAll(); err != nil {
		t.Fatalf("resumeAll after killing the stopped process: %v", err)
	}
}

// The originals are not the harness's children, so it cannot Wait on them.
func TestKillAProcessTheHarnessDidNotStart(t *testing.T) {
	h := spawnHarness(t)
	w := newWorkerProc(h.root, 1)
	// The shell exits at once, orphaning the process as start-system.sh does.
	out, err := exec.Command("sh", "-c", `"$1" > "$2" 2>&1 & echo $!`, "sh", w.bin, w.log).Output()
	if err != nil {
		t.Fatal(err)
	}
	if w.pid, err = strconv.Atoi(strings.TrimSpace(string(out))); err != nil {
		t.Fatal(err)
	}
	killAtEnd(t, h, w)
	// The shell may still be between fork and exec.
	if ok, _ := waitFor(context.Background(), h.opt.poll, 5*time.Second, func() bool { return alive(w) }); !ok {
		t.Fatalf("orphan did not start: %q", commandOf(w.pid))
	}

	if _, err := h.kill(w); err != nil {
		t.Fatalf("kill: %v", err)
	}
	if exists(w.pid) {
		t.Fatalf("pid %d still exists after kill", w.pid)
	}
}

// A process that cannot be recorded in .pids would escape stop-system.sh, so
// it must not survive.
func TestLaunchKillsAChildItCannotRecord(t *testing.T) {
	h := spawnHarness(t)
	if err := os.Remove(filepath.Join(h.root, ".pids")); err != nil {
		t.Fatal(err)
	}
	w := newWorkerProc(h.root, 1)
	killAtEnd(t, h, w)
	err := h.launch(w, "worker", nil, os.O_TRUNC)
	if err == nil || !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("launch without .pids = %v, want a not-exist error", err)
	}
	if w.pid == 0 || exists(w.pid) {
		t.Fatalf("pid %d was left running", w.pid)
	}
	if _, err := os.Stat(filepath.Join(h.root, ".pids")); err == nil {
		t.Fatal("launch created .pids")
	}
}

func TestUnexpectedExitFailsTheRun(t *testing.T) {
	h := spawnHarness(t)
	mustStartWorker(t, h) // a healthy one
	if r := h.checkExits(); !r.pass {
		t.Fatalf("healthy cluster failed: %v", r.evidence)
	}

	w := newWorkerProc(h.root, 2)
	if err := h.launch(w, "worker", []string{"--exit"}, os.O_TRUNC); err != nil {
		t.Fatal(err)
	}
	h.cl.workers = append(h.cl.workers, w)
	if !waitGone(w, 5*time.Second) {
		t.Fatal("stand-in did not exit")
	}
	r := h.checkExits()
	if r.pass || len(r.evidence) != 1 {
		t.Fatalf("pass=%t evidence=%v, want one unexpected exit", r.pass, r.evidence)
	}
	if e := r.evidence[0]; !strings.Contains(e, w.String()) || !strings.Contains(e, "exit status 3") {
		t.Fatalf("evidence %q does not name the worker and its exit status", e)
	}
}

// A restart keeps the old log, marks where the new process's lines begin, and
// takes the old process's place.
func TestRestartCoordinator(t *testing.T) {
	h := spawnHarness(t)
	startCoordinators(t, h)
	old := h.cl.coords[1]

	if _, err := h.restartCoordinator("node2"); err == nil {
		t.Fatal("restarted a node that is still running")
	}
	if _, err := h.restartCoordinator("node9"); err == nil {
		t.Fatal("restarted an unknown node")
	}

	appendLine(t, old.log, "old process's last line")
	if _, err := h.kill(old); err != nil {
		t.Fatal(err)
	}
	oldLines := readLines(old.log)

	c, err := h.restartCoordinator("node2")
	if err != nil {
		t.Fatalf("restartCoordinator: %v", err)
	}
	killAtEnd(t, h, c)
	if h.cl.coords[1] != c || len(h.cl.coords) != 3 {
		t.Fatalf("coords = %v, want the new node2 in the old one's place", h.cl.coords)
	}
	if !alive(c) || c.pid == old.pid {
		t.Fatalf("restarted %s is not a new running process", c)
	}
	if err := checkArgs(c, coordinatorArgs(h.root, "node2")); err != nil {
		t.Fatal(err)
	}
	if !strings.HasSuffix(pidsFile(t, h), fmt.Sprintf("\ncoordinator-node2 %d\n", c.pid)) {
		t.Fatalf(".pids does not end with the new process: %q", pidsFile(t, h))
	}

	if c.logStart != len(oldLines) {
		t.Fatalf("logStart = %d, want %d", c.logStart, len(oldLines))
	}
	ok, _ := waitFor(context.Background(), h.opt.poll, 5*time.Second, func() bool {
		return len(linesFrom(c.log, c.logStart)) >= 2
	})
	if !ok {
		t.Fatalf("no new lines after line %d: %q", c.logStart, readLines(c.log))
	}
	if got := readLines(c.log)[:len(oldLines)]; strings.Join(got, "\n") != strings.Join(oldLines, "\n") {
		t.Fatalf("the old log was not kept:\n%q\nwant\n%q", got, oldLines)
	}
}

// By its log alone a SIGKILLed leader leads forever, even after a restart that
// appends to the same log.
func TestCurrentLeader(t *testing.T) {
	h := spawnHarness(t)
	startCoordinators(t, h)
	wantLeader := func(when, node string) {
		t.Helper()
		if c, err := h.currentLeader(); err != nil || c.node != node {
			t.Fatalf("%s: leader = %v, %v; want %s", when, c, err, node)
		}
	}
	wantErr := func(when string, want error) {
		t.Helper()
		if c, err := h.currentLeader(); !errors.Is(err, want) {
			t.Fatalf("%s: leader = %v, %v; want error %q", when, c, err, want)
		}
	}
	node1, node2, node3 := h.cl.coords[0], h.cl.coords[1], h.cl.coords[2]

	wantErr("before any election", errNoLeader)
	appendLine(t, node1.log, becameLeader)
	wantLeader("after the first election", "node1")

	if _, err := h.kill(node1); err != nil {
		t.Fatal(err)
	}
	wantErr("leader killed, nobody elected", errNoLeader)
	appendLine(t, node2.log, becameLeader)
	wantLeader("after the second election", "node2")

	c, err := h.restartCoordinator("node1")
	if err != nil {
		t.Fatal(err)
	}
	killAtEnd(t, h, c)
	wantLeader("old leader restarted on its old log", "node2")

	appendLine(t, node3.log, becameLeader)
	wantErr("two claims", errTwoLeaders)
	appendLine(t, node2.log, lostLeadership)
	wantLeader("after the old one steps down", "node3")

	if err := h.sig.send(node3, syscall.SIGSTOP); err != nil {
		t.Fatal(err)
	}
	wantErr("leader stopped", errNoLeader)
	appendLine(t, c.log, becameLeader)
	wantLeader("restarted node elected", "node1")
}

// The guard must see a difference anywhere in a command line, including past
// the width ps would normally cut it to.
func TestCheckArgsCatchesDrift(t *testing.T) {
	h := spawnHarness(t)
	w := newWorkerProc(h.root, 1)
	args := []string{"--padding", strings.Repeat("x", 3000), "--last", "1s"}
	if err := h.launch(w, "worker", args, os.O_TRUNC); err != nil {
		t.Fatal(err)
	}
	killAtEnd(t, h, w)

	if err := checkArgs(w, args); err != nil {
		t.Fatalf("identical arguments refused: %v", err)
	}
	changed := append(append([]string{}, args[:3]...), "2s")
	if err := checkArgs(w, changed); err == nil {
		t.Fatal("a changed last argument was not noticed")
	}
	if err := checkArgs(w, args[:2]); err == nil {
		t.Fatal("a missing flag was not noticed")
	}
}

// The marker counts only once every named node's own database has it.
func TestWaitForRow(t *testing.T) {
	h := spawnHarness(t)
	open := func(node string) *store.Store {
		if err := os.Mkdir(filepath.Join(h.root, "data", node), 0o755); err != nil {
			t.Fatal(err)
		}
		st, err := store.Open(dbPath(h.root, node))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { st.Close() })
		return st
	}
	marker := &pb.Job{Id: "marker", Payload: []byte("m")}
	st1, st2 := open("node1"), open("node2")
	if err := st1.Save(marker); err != nil {
		t.Fatal(err)
	}
	// An older row on node2 must not pass for the marker.
	if err := st2.Save(&pb.Job{Id: "older", Payload: []byte("o")}); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	err := h.waitForRow(ctx, "marker", 200*time.Millisecond, nodeIDs) // node3 has no database
	if err == nil || !strings.HasSuffix(err.Error(), "on node2, node3") {
		t.Fatalf("err = %v, want it to name node2 and node3", err)
	}
	if err := h.waitForRow(ctx, "marker", 200*time.Millisecond, []string{"node1"}); err != nil {
		t.Fatalf("node1 has the marker: %v", err)
	}

	late := make(chan error, 1)
	go func() {
		time.Sleep(100 * time.Millisecond)
		late <- st2.Save(marker)
	}()
	if err := h.waitForRow(ctx, "marker", 5*time.Second, []string{"node1", "node2"}); err != nil {
		t.Fatalf("node2 applied the marker late: %v", err)
	}
	if err := <-late; err != nil {
		t.Fatal(err)
	}
}

// Two matching nodes are not enough: the third must be back.
func TestCheckConsistentNeedsAllThreeNodes(t *testing.T) {
	h := &harness{}
	rows := []row{{ID: "1", Status: pb.JobStatus_COMPLETED}}
	st := &state{ref: rows, refNode: "node1", snaps: map[string][]row{}}
	for _, node := range nodeIDs {
		st.live = append(st.live, &proc{node: node})
		st.snaps[node] = rows
	}
	if r := h.checkConsistent(st); !r.pass {
		t.Fatalf("three matching nodes failed: %v", r.evidence)
	}
	st.live = st.live[:2]
	r := h.checkConsistent(st)
	if r.pass || !strings.Contains(strings.Join(r.evidence, "\n"), "2 of 3 nodes live: node1, node2") {
		t.Fatalf("two live nodes: pass=%t evidence=%v", r.pass, r.evidence)
	}
}

// The harness's topology and start-system.sh's are separate copies. checkArgs
// compares them on a live cluster; this catches a mismatch without one.
func TestTopologyMatchesStartScript(t *testing.T) {
	script, err := os.ReadFile("../../start-system.sh")
	if err != nil {
		t.Fatal(err)
	}
	for name, vals := range map[string][]string{
		"GRPC_ADDRS": coordinatorAddrs, "RAFT_ADDRS": raftAddrs, "NODE_IDS": nodeIDs,
	} {
		if want := name + "=(" + strings.Join(vals, " ") + ")\n"; !bytes.Contains(script, []byte(want)) {
			t.Errorf("start-system.sh does not contain %q", want)
		}
	}
}
