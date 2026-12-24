package main

import (
	"context"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"job-queue/internal/client"
	pb "job-queue/proto"
)

// alreadyResolved judges the error client.Call returns. A redirect and "this
// lease is over" share a status code, so a call that gave up on redirects must
// not look like a finished job: the worker would drop its report as settled.
func TestAlreadyResolvedReadsCallErrors(t *testing.T) {
	redirect, err := status.New(codes.FailedPrecondition, "not leader").WithDetails(&pb.NotLeader{})
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		name   string
		answer error
		gaveUp bool
		want   bool
	}{
		{"gave up on redirects", redirect.Err(), true, false},
		{"gave up on a dead node", status.Error(codes.Unavailable, "refused"), true, false},
		{"stale attempt", status.Error(codes.FailedPrecondition, "stale attempt"), false, true},
		{"unknown job", status.Error(codes.NotFound, "no such job"), false, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			cl, err := client.New([]string{"127.0.0.1:1"}) // never dialed
			if err != nil {
				t.Fatal(err)
			}
			defer cl.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()

			err = cl.Call(ctx, "CompleteJob", func(context.Context, pb.JobQueueClient) error {
				if c.gaveUp {
					cancel() // out of time: this answer is the last
				}
				return c.answer
			})
			if gaveUp := err != nil && strings.Contains(err.Error(), "gave up after"); gaveUp != c.gaveUp {
				t.Fatalf("Call = %v, want gave up = %v", err, c.gaveUp)
			}
			if got := alreadyResolved(err); got != c.want {
				t.Fatalf("alreadyResolved(%v) = %v, want %v", err, got, c.want)
			}
		})
	}
}
