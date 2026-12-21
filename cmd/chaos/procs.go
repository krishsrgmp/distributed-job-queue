package main

import (
	"bufio"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

// proc is one process recorded in .pids, by start-system.sh or by launch.
type proc struct {
	role  string // "coordinator-node1" or "worker-2"
	pid   int
	log   string // absolute path of its log file
	bin   string // absolute path of the binary it must be running
	node  string // coordinators only: node1..node3
	index int    // workers only: N in logs/worker-N.log

	// logStart is how many lines the log held when this process started. Only
	// later lines are its own: a restarted coordinator appends to the old log.
	logStart int
	// killedAt is when the harness killed it, or zero.
	killedAt time.Time
	// exited and exitState are set only for processes the harness started
	// itself. exited is closed once the process has exited and been reaped;
	// exitState may be read after that.
	exited    <-chan struct{}
	exitState string
}

func newCoordinatorProc(root, node string) *proc {
	return &proc{
		role: "coordinator-" + node,
		log:  filepath.Join(root, "logs", "coordinator-"+node+".log"),
		bin:  filepath.Join(root, "bin", "coordinator"),
		node: node,
	}
}

func newWorkerProc(root string, index int) *proc {
	return &proc{
		role:  fmt.Sprintf("worker-%d", index),
		log:   filepath.Join(root, "logs", fmt.Sprintf("worker-%d.log", index)),
		bin:   filepath.Join(root, "bin", "worker"),
		index: index,
	}
}

// hasExited reports whether a process the harness started has exited. For the
// originals, which are not its children, it is always false.
func (p *proc) hasExited() bool {
	select {
	case <-p.exited: // a nil channel never receives
		return true
	default:
		return false
	}
}

// condition describes what became of p, for error messages.
func (p *proc) condition() string {
	switch {
	case !p.killedAt.IsZero():
		return "killed by the harness"
	case p.hasExited():
		return "exited: " + p.exitState
	case alive(p):
		return "running"
	default:
		return "gone"
	}
}

func (p *proc) String() string { return fmt.Sprintf("%s pid=%d", p.role, p.pid) }

// cluster is the set of processes from one run: what start-system.sh started,
// plus what the harness added.
type cluster struct {
	coords  []*proc // one per node; a restarted node's new process replaces its old one
	workers []*proc // in .pids order, which is worker-1..worker-N; dead workers stay
}

func (cl *cluster) all() []*proc {
	return append(append([]*proc{}, cl.coords...), cl.workers...)
}

// loadPids parses .pids. Coordinator lines carry their node id in the role
// ("coordinator-node1 123"); worker lines carry none ("worker 456"), so the
// k-th worker line is matched to logs/worker-k.log, the order start-system.sh
// writes them in.
func loadPids(root string) (*cluster, error) {
	f, err := os.Open(filepath.Join(root, ".pids"))
	if err != nil {
		return nil, err
	}
	defer f.Close()

	cl := &cluster{}
	sc := bufio.NewScanner(f)
	for line := 1; sc.Scan(); line++ {
		fields := strings.Fields(sc.Text())
		if len(fields) == 0 {
			continue
		}
		if len(fields) < 2 {
			return nil, fmt.Errorf(".pids line %d: want \"<role> <pid>\", got %q", line, sc.Text())
		}
		pid, err := strconv.Atoi(fields[1])
		if err != nil || pid <= 1 {
			return nil, fmt.Errorf(".pids line %d: bad pid %q", line, fields[1])
		}
		role := fields[0]
		switch {
		case strings.HasPrefix(role, "coordinator-"):
			p := newCoordinatorProc(root, strings.TrimPrefix(role, "coordinator-"))
			p.pid = pid
			cl.coords = append(cl.coords, p)
		case role == "worker":
			p := newWorkerProc(root, len(cl.workers)+1)
			p.pid = pid
			cl.workers = append(cl.workers, p)
		default:
			return nil, fmt.Errorf(".pids line %d: unknown role %q", line, role)
		}
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	return cl, nil
}

// commandOf returns the command line of pid, or "" if it is gone. -ww keeps ps
// from cutting it to the width of a terminal.
func commandOf(pid int) string {
	out, err := exec.Command("ps", "-ww", "-o", "command=", "-p", strconv.Itoa(pid)).Output()
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(out))
}

// isOurs reports whether p's PID is still running the binary start-system.sh
// launched it as. Same guard as stop-system.sh, but stricter: a coordinator
// PID must be running bin/coordinator, not just one of our two binaries. This
// protects against the OS having recycled the PID onto something unrelated.
func isOurs(p *proc) (bool, string) {
	cmd := commandOf(p.pid)
	return cmd != "" && strings.Contains(cmd, p.bin), cmd
}

// alive reports whether p is still one of our running processes. One the
// harness killed, or saw exit, stays dead even if its PID is reused.
func alive(p *proc) bool {
	if !p.killedAt.IsZero() || p.hasExited() {
		return false
	}
	ok, _ := isOurs(p)
	return ok
}

// signaler sends signals to exact PIDs, and remembers every process it has
// SIGSTOPped so cleanup can resume it whatever happens.
type signaler struct {
	logf func(string, ...any)

	mu      sync.Mutex
	stopped map[int]*proc
	pauses  []pause // every SIGSTOP sent, for check 5
}

func newSignaler(logf func(string, ...any)) *signaler {
	return &signaler{logf: logf, stopped: map[int]*proc{}}
}

// send checks p is still ours, then signals exactly its PID.
func (s *signaler) send(p *proc, sig syscall.Signal) error {
	_, err := s.sendAt(p, sig)
	return err
}

// sendAt is send, and also returns the instant just before the kill syscall.
// The check that p is ours runs ps first, which takes long enough to distort a
// measurement started before the call. A process already dead is refused.
func (s *signaler) sendAt(p *proc, sig syscall.Signal) (time.Time, error) {
	if !p.killedAt.IsZero() || p.hasExited() {
		return time.Time{}, fmt.Errorf("refusing to send %s to %s: already dead (%s)", sigName(sig), p, p.condition())
	}
	ok, cmd := isOurs(p)
	if !ok {
		return time.Time{}, fmt.Errorf("refusing to send %s to %s: not one of ours (cmd: %q)", sigName(sig), p, cmd)
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if sig == syscall.SIGSTOP {
		// Record before sending: if the send half-succeeds we still resume it.
		s.stopped[p.pid] = p
	}
	at := time.Now()
	if err := syscall.Kill(p.pid, sig); err != nil {
		return time.Time{}, fmt.Errorf("send %s to %s: %w", sigName(sig), p, err)
	}
	if sig == syscall.SIGSTOP {
		s.pauses = append(s.pauses, pause{p: p, at: at, lines: len(readLines(p.log))})
	}
	if sig == syscall.SIGCONT || sig == syscall.SIGKILL {
		// Nothing left to resume. SIGKILL ends even a stopped process.
		delete(s.stopped, p.pid)
	}
	s.logf("sent %s to %s", sigName(sig), p)
	return at, nil
}

// isStopped reports whether the harness currently holds p stopped.
func (s *signaler) isStopped(p *proc) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.stopped[p.pid]
	return ok
}

// resumeAll SIGCONTs every process the harness stopped and has not resumed.
// It returns an error describing any it could not resume.
func (s *signaler) resumeAll() error {
	s.mu.Lock()
	pending := make([]*proc, 0, len(s.stopped))
	for _, p := range s.stopped {
		pending = append(pending, p)
	}
	s.mu.Unlock()
	sort.Slice(pending, func(i, j int) bool { return pending[i].pid < pending[j].pid })

	var errs []error
	for _, p := range pending {
		if err := s.send(p, syscall.SIGCONT); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func sigName(sig syscall.Signal) string {
	switch sig {
	case syscall.SIGSTOP:
		return "SIGSTOP"
	case syscall.SIGCONT:
		return "SIGCONT"
	case syscall.SIGKILL:
		return "SIGKILL"
	default:
		return sig.String()
	}
}
