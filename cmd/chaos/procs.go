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
)

// proc is one process start-system.sh recorded in .pids.
type proc struct {
	role  string // "coordinator-node1" or "worker-2"
	pid   int
	log   string // absolute path of its log file
	bin   string // absolute path of the binary it must be running
	node  string // coordinators only: node1..node3
	index int    // workers only: N in logs/worker-N.log
}

func (p *proc) String() string { return fmt.Sprintf("%s pid=%d", p.role, p.pid) }

// cluster is the set of processes from one start-system.sh run.
type cluster struct {
	coords  []*proc // in .pids order
	workers []*proc // in .pids order, which is worker-1..worker-N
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
			node := strings.TrimPrefix(role, "coordinator-")
			cl.coords = append(cl.coords, &proc{
				role: role,
				pid:  pid,
				log:  filepath.Join(root, "logs", "coordinator-"+node+".log"),
				bin:  filepath.Join(root, "bin", "coordinator"),
				node: node,
			})
		case role == "worker":
			idx := len(cl.workers) + 1
			cl.workers = append(cl.workers, &proc{
				role:  fmt.Sprintf("worker-%d", idx),
				pid:   pid,
				log:   filepath.Join(root, "logs", fmt.Sprintf("worker-%d.log", idx)),
				bin:   filepath.Join(root, "bin", "worker"),
				index: idx,
			})
		default:
			return nil, fmt.Errorf(".pids line %d: unknown role %q", line, role)
		}
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	return cl, nil
}

// commandOf returns the command line of pid, or "" if it is gone.
func commandOf(pid int) string {
	out, err := exec.Command("ps", "-o", "command=", "-p", strconv.Itoa(pid)).Output()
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

// alive reports whether p is still one of our running processes.
func alive(p *proc) bool {
	ok, _ := isOurs(p)
	return ok
}

// signaler sends signals to exact PIDs, and remembers every process it has
// SIGSTOPped so cleanup can resume it whatever happens.
type signaler struct {
	logf func(string, ...any)

	mu      sync.Mutex
	stopped map[int]*proc
}

func newSignaler(logf func(string, ...any)) *signaler {
	return &signaler{logf: logf, stopped: map[int]*proc{}}
}

// send checks p is still ours, then signals exactly its PID.
func (s *signaler) send(p *proc, sig syscall.Signal) error {
	ok, cmd := isOurs(p)
	if !ok {
		return fmt.Errorf("refusing to send %s to %s: not one of ours (cmd: %q)", sigName(sig), p, cmd)
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if sig == syscall.SIGSTOP {
		// Record before sending: if the send half-succeeds we still resume it.
		s.stopped[p.pid] = p
	}
	if err := syscall.Kill(p.pid, sig); err != nil {
		return fmt.Errorf("send %s to %s: %w", sigName(sig), p, err)
	}
	if sig == syscall.SIGCONT {
		delete(s.stopped, p.pid)
	}
	s.logf("sent %s to %s", sigName(sig), p)
	return nil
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
