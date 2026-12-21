package client

import (
	"context"

	"github.com/google/uuid"

	pb "job-queue/proto"
)

// Submit enqueues one job, safely retryable.
//
// It generates the idempotency key here, once, before Call's retry loop
// starts, so every retry of this one logical submit carries the same key.
// That matters most when a first attempt commits but its response is lost
// (a timeout, or a leader dying right after it applied the entry): the retry
// reaches the cluster with the same key and gets the original job back instead
// of creating a second one. A key generated inside the retry callback would
// differ on every attempt and deduplicate nothing.
func (c *Client) Submit(ctx context.Context, payload []byte, runAfter int64) (id string, deduplicated bool, err error) {
	return c.SubmitWithKey(ctx, uuid.NewString(), payload, runAfter)
}

// SubmitWithKey is Submit with a caller-chosen key, for callers that need to
// know the key, for example to resubmit the same logical job later. The key
// must be the same on every attempt at one logical job and different for
// different jobs.
func (c *Client) SubmitWithKey(ctx context.Context, key string, payload []byte, runAfter int64) (id string, deduplicated bool, err error) {
	err = c.Call(ctx, "SubmitJob", func(ctx context.Context, cl pb.JobQueueClient) error {
		resp, err := cl.SubmitJob(ctx, &pb.SubmitJobRequest{
			Payload:        payload,
			RunAfter:       runAfter,
			IdempotencyKey: key,
		})
		if err != nil {
			return err
		}
		id, deduplicated = resp.Id, resp.Deduplicated
		return nil
	})
	return id, deduplicated, err
}
