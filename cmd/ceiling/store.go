package main

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log"
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"

	"job-queue/internal/effects"
)

// jobList stands in for the coordinator in store mode: it hands out each job id
// once, at no cost.
type jobList struct {
	ids  []string
	next atomic.Int64
}

func newJobList(n int) *jobList {
	l := &jobList{ids: make([]string, n)}
	for i := range l.ids {
		l.ids[i] = uuid.NewString() // as the coordinator does
	}
	return l
}

func (l *jobList) take() (id string, ok bool) {
	i := l.next.Add(1) - 1
	if i >= int64(len(l.ids)) {
		return "", false
	}
	return l.ids[i], true
}

// taken returns the ids handed out so far.
func (l *jobList) taken() []string {
	return l.ids[:min(l.next.Load(), int64(len(l.ids)))]
}

// flushers keep the disk busy: each appends a line to its own file and syncs it,
// over and over. They use the execution record's writer, whose Sync is the same
// full flush to the disk that Raft's log makes for every commit.
type flushers struct {
	files  []*effects.Writer
	counts []atomic.Int64
	quit   chan struct{}
	wg     sync.WaitGroup
	mu     sync.Mutex
	err    error // the first one
}

// startFlushers returns once every flusher has flushed at least once.
func startFlushers(dir string, n int) (*flushers, error) {
	f := &flushers{counts: make([]atomic.Int64, n), quit: make(chan struct{})}
	first := make(chan struct{}, n)
	for i := range n {
		id := fmt.Sprintf("flusher-%d", i+1)
		w, err := effects.Open(dir, id)
		if err != nil {
			f.stop()
			return nil, err
		}
		f.files = append(f.files, w)
		f.wg.Add(1)
		go func() {
			defer f.wg.Done()
			rec := effects.Record{JobID: uuid.NewString(), WorkerID: id, ExecutionID: uuid.NewString(), Outcome: effects.OutcomeSuccess}
			for {
				select {
				case <-f.quit:
					return
				default:
				}
				rec.AtUnixNano = time.Now().UnixNano()
				err := w.Append(rec)
				if err != nil {
					f.mu.Lock()
					if f.err == nil {
						f.err = fmt.Errorf("%s: %w", id, err)
					}
					f.mu.Unlock()
				}
				if err != nil || f.counts[i].Add(1) == 1 {
					first <- struct{}{}
				}
				if err != nil {
					return
				}
			}
		}()
	}
	for range n {
		<-first
	}
	return f, nil
}

func (f *flushers) read() []int64 {
	out := make([]int64, len(f.counts))
	for i := range f.counts {
		out[i] = f.counts[i].Load()
	}
	return out
}

// stop ends every flusher and returns the first error any of them had.
func (f *flushers) stop() error {
	close(f.quit)
	f.wg.Wait()
	for _, w := range f.files {
		w.Close()
	}
	return f.err
}

// flushRates is each flusher's flushes per second between two readings.
func flushRates(before, after []int64, elapsed time.Duration) []float64 {
	var rates []float64
	for i := range after {
		rates = append(rates, float64(after[i]-before[i])/elapsed.Seconds())
	}
	return rates
}

func joinRates(rates []float64) string {
	if len(rates) == 0 {
		return "none"
	}
	var out []string
	for _, r := range rates {
		out = append(out, fmt.Sprintf("%.0f", r))
	}
	return strings.Join(out, ", ")
}

// measureStore does one run in store mode: C writers, each with its own handle
// on one new effect store. With no options nothing else from this project uses
// the disk, and a writer starts its next effect as soon as the last one is
// applied. So the lock is seldom free for long, unlike in full mode, where a
// poller has other steps to do between two effects.
func measureStore(o options) (*result, error) {
	path := filepath.Join(o.effectsDir, effects.AppliedFile)
	if _, err := os.Stat(path); err == nil {
		return nil, fmt.Errorf("%s already exists; use a new --effects-dir", path)
	} else if !errors.Is(err, fs.ErrNotExist) {
		return nil, err
	}

	jobs := newJobList(o.jobs)
	writers := make([]*poller, o.concurrency)
	for i := range writers {
		applied, err := effects.OpenApplied(o.effectsDir)
		if err != nil {
			return nil, err
		}
		writers[i] = &poller{id: fmt.Sprintf("poller-%03d", i+1), applied: applied, jobs: jobs, stopAt: o.duration, pause: o.pause}
		defer writers[i].close()
	}

	fl, err := startFlushers(o.effectsDir, o.flushers)
	if err != nil {
		return nil, err
	}
	log.Printf("ceiling: starting %d writer(s), %s mode, %d flusher(s), average pause %s", o.concurrency, o.mode, o.flushers, o.pause)
	flushStart, flushedBefore := time.Now(), fl.read()
	before, beforeErr := sampleCPU(nil)
	samples, start, wall, runErr := runPollers(writers)
	after, cpuErr := sampleCPU(nil)
	rates := flushRates(flushedBefore, fl.read(), time.Since(flushStart))
	if err := errors.Join(fl.stop(), beforeErr); err != nil {
		return nil, err
	}
	share := busiestShare(writers)
	if runErr != nil {
		return nil, stoppedEarly(len(samples), o.jobs, wall, fmt.Errorf("%.0f%% by one writer: %w", 100*share, runErr))
	}
	if cpuErr != nil {
		return nil, cpuErr
	}

	applied, err := effects.ReadApplied(o.effectsDir)
	if err != nil {
		return nil, err
	}
	if err := checkEffects(jobs.taken(), applied); err != nil {
		return nil, err
	}
	if err := checkWall(wall, o); err != nil {
		return nil, err
	}
	r := newResult(o.mode, 0, o.concurrency, samples, start, wall, 0, cpuUsage(before, after))
	r.BusiestShare = share
	r.Flushes = rates
	var paused time.Duration
	for _, w := range writers {
		paused += w.paused
	}
	r.PauseMS = ms(paused) / float64(len(samples))
	return r, nil
}

// busiestShare is the largest part of the effects applied by one writer. Near 1,
// the others were shut out, and the throughput is that of a single writer.
func busiestShare(writers []*poller) float64 {
	total, most := 0, 0
	for _, w := range writers {
		total += len(w.samples)
		most = max(most, len(w.samples))
	}
	if total == 0 {
		return 0
	}
	return float64(most) / float64(total)
}

// randomPause returns a random time from 0.6 to 1.4 times the average. With equal
// pauses the writers could fall into step and never want the lock together.
func randomPause(average time.Duration) time.Duration {
	return time.Duration((0.6 + 0.8*rand.Float64()) * float64(average))
}

// runStore applies effects until the list is empty or the time is up. The pause
// comes first, so the writers do not all want the lock at the start.
func (p *poller) runStore(ctx context.Context, start time.Time) error {
	for ctx.Err() == nil && (p.stopAt == 0 || time.Since(start) < p.stopAt) {
		if p.pause > 0 {
			began := time.Now()
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(randomPause(p.pause)):
			}
			p.paused += time.Since(began)
		}
		job, ok := p.jobs.take()
		if !ok {
			return nil
		}
		execution := uuid.NewString()
		t := time.Now()
		if err := p.apply(job, execution, 1); err != nil {
			return err
		}
		done := time.Now()
		p.samples = append(p.samples, sample{effect: done.Sub(t), doneAt: done.Sub(start)})
	}
	return nil
}
