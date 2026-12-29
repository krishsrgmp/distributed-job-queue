package main

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"

	"job-queue/internal/client"
	"job-queue/internal/effects"
	pb "job-queue/proto"
)

var errQueueEmpty = errors.New("queue empty")

// errStoreTimeout is a poller that could not get the shared effect store's lock
// within the store's busy timeout, because the others kept taking it. The run
// has failed, but it says something about the setup: see exitStoreTimeout.
var errStoreTimeout = errors.New("effect store lock timeout")

// asStoreTimeout marks err as errStoreTimeout if SQLite reported SQLITE_BUSY.
func asStoreTimeout(err error) error {
	var se *sqlite.Error
	if errors.As(err, &se) && se.Code()&0xff == sqlite3.SQLITE_BUSY {
		return fmt.Errorf("%w: %w", errStoreTimeout, err)
	}
	return err
}

// sample is how long each step of one job took. A step that the mode does not
// have stays 0.
type sample struct {
	poll, record, effect, complete time.Duration
	doneAt                         time.Duration // acknowledged, since the common start
}

// poller does what a worker does for each job, without the simulated work, the
// failures, the heartbeats and the logging. Like a worker process, it has its
// own client and, in full mode, its own record file and its own handle on the
// shared effect store. In store mode it has only the last of these.
type poller struct {
	id      string
	c       *client.Client        // nil in store mode
	records *effects.Writer       // only in full mode
	applied *effects.AppliedStore // nil in coordinator mode
	jobs    *jobList              // only in store mode, as are the next three
	stopAt  time.Duration         // since the start; 0 means when jobs runs out
	pause   time.Duration         // average, before each effect
	paused  time.Duration         // the time really spent pausing
	samples []sample
}

func newPoller(id string, o options) (*poller, error) {
	c, err := client.New(o.coordinators)
	if err != nil {
		return nil, err
	}
	p := &poller{id: id, c: c}
	if o.mode == modeFull {
		if p.records, err = effects.Open(o.effectsDir, id); err != nil {
			p.close()
			return nil, err
		}
		if p.applied, err = effects.OpenApplied(o.effectsDir); err != nil {
			p.close()
			return nil, err
		}
	}
	return p, nil
}

func (p *poller) close() {
	if p.c != nil {
		p.c.Close()
	}
	if p.records != nil {
		p.records.Close()
	}
	if p.applied != nil {
		p.applied.Close()
	}
}

// warmUp connects the client to the leader. A heartbeat for a job that does not
// exist does that and nothing else: followers redirect it, and the leader
// answers NotFound without writing to the log.
func (p *poller) warmUp() error {
	err := p.c.Call(context.Background(), "SendHeartbeat", func(ctx context.Context, cl pb.JobQueueClient) error {
		_, err := cl.SendHeartbeat(ctx, &pb.SendHeartbeatRequest{Id: "ceiling-warm-up", Attempt: 1})
		return err
	})
	if status.Code(err) != codes.NotFound {
		return fmt.Errorf("%s: warm-up: want NotFound from the leader, got: %v", p.id, err)
	}
	return nil
}

// runPollers starts every poller at the same moment and waits for all of them.
// The wall-clock time ends at the last acknowledged completion. The first error
// stops every poller.
func runPollers(pollers []*poller) (samples []sample, start time.Time, wall time.Duration, err error) {
	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)

	begin := make(chan struct{}) // closed once start is set
	var wg sync.WaitGroup
	for _, p := range pollers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-begin
			if err := p.run(ctx, start); err != nil {
				cancel(fmt.Errorf("%s: %w", p.id, err))
			}
		}()
	}
	start = time.Now()
	close(begin)
	wg.Wait()

	for _, p := range pollers {
		samples = append(samples, p.samples...)
	}
	return samples, start, lastDone(samples), context.Cause(ctx)
}

// run takes jobs until the queue is empty. Nothing is submitted or requeued
// during a run that counts, so an empty queue stays empty.
func (p *poller) run(ctx context.Context, start time.Time) error {
	if p.jobs != nil {
		return p.runStore(ctx, start)
	}
	for ctx.Err() == nil {
		var s sample
		t := time.Now()
		lap := func() time.Duration {
			now := time.Now()
			d := now.Sub(t)
			t = now
			return d
		}

		job, err := p.poll(ctx)
		if errors.Is(err, errQueueEmpty) {
			return nil
		}
		if err != nil {
			return err
		}
		s.poll = lap()
		if job.Attempt != 1 {
			return fmt.Errorf("job %s arrived on attempt %d, so the coordinator requeued it", job.Id, job.Attempt)
		}

		if p.records != nil {
			execution := uuid.NewString()
			err := p.records.Append(effects.Record{
				JobID:       job.Id,
				WorkerID:    p.id,
				ExecutionID: execution,
				Outcome:     effects.OutcomeSuccess,
				RetryCount:  job.RetryCount,
				AtUnixNano:  time.Now().UnixNano(),
			})
			if err != nil {
				return err
			}
			s.record = lap()

			if err := p.apply(job.Id, execution, job.Attempt); err != nil {
				return err
			}
			s.effect = lap()
		}

		err = p.call(ctx, "CompleteJob", func(ctx context.Context, cl pb.JobQueueClient) error {
			_, err := cl.CompleteJob(ctx, &pb.CompleteJobRequest{Id: job.Id, Attempt: job.Attempt})
			return err
		})
		if err != nil {
			return fmt.Errorf("job %s: %w", job.Id, err)
		}
		s.complete = lap()
		s.doneAt = t.Sub(start)
		p.samples = append(p.samples, s)
	}
	return nil
}

// apply applies a job's effect in the shared store. Full and store mode both use
// it, so their times for this step are comparable.
func (p *poller) apply(jobID, execution string, attempt int32) error {
	winner, won, err := p.applied.Apply(effects.Applied{
		JobID:       jobID,
		ExecutionID: execution,
		WorkerID:    p.id,
		Attempt:     attempt,
		AtUnixNano:  time.Now().UnixNano(),
	})
	if err != nil {
		return asStoreTimeout(err)
	}
	if !won {
		return fmt.Errorf("job %s already had an effect, from %s", jobID, winner.WorkerID)
	}
	return nil
}

func (p *poller) poll(ctx context.Context) (*pb.Job, error) {
	var job *pb.Job
	err := p.call(ctx, "PollJob", func(ctx context.Context, cl pb.JobQueueClient) error {
		resp, err := cl.PollJob(ctx, &pb.PollJobRequest{})
		if err != nil {
			return err
		}
		job = resp.Job
		return nil
	})
	if status.Code(err) == codes.NotFound {
		return nil, errQueueEmpty
	}
	return job, err
}

// call is client.Call, except that it returns the first try's error even if a
// later try succeeded. A retry includes a wait of 250 ms or more, so a run with
// one is not a measurement of the coordinator.
func (p *poller) call(ctx context.Context, op string, fn func(context.Context, pb.JobQueueClient) error) error {
	var first error
	err := p.c.Call(ctx, op, func(ctx context.Context, cl pb.JobQueueClient) error {
		err := fn(ctx, cl)
		if first == nil {
			first = err
		}
		return err
	})
	if first != nil {
		err = first
	}
	if err != nil {
		return fmt.Errorf("%s: %w", op, err)
	}
	return nil
}
