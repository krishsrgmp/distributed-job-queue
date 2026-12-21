package fsm

import (
	"fmt"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	pb "job-queue/proto"
)

// The encoders below are the only supported way to build a Raft log entry.
// They exist so the "leader resolves all non-determinism before proposing"
// rule has exactly one place to live: the id is generated here, the clock is
// read here, and Apply never does either.
//
// Every encoder stamps now itself rather than taking it as a parameter,
// because a caller that forgets to set it would produce a command with
// now_unix == 0 — which silently makes every delayed job eligible instead of
// failing loudly.

// EncodeSubmit builds a submit command and returns it alongside the job id it
// generated. key is the client's idempotency key, passed through as given (or
// empty). If Apply deduplicates the submit, the generated id is never used, so
// the handler must answer with the id in Apply's SubmitResult, not this one.
func EncodeSubmit(payload []byte, runAfter int64, key string) ([]byte, string, error) {
	id := uuid.NewString()
	data, err := encode(&pb.Command{
		Type:           pb.CommandType_CMD_SUBMIT,
		NowUnix:        time.Now().Unix(),
		Id:             id,
		Payload:        payload,
		RunAfter:       runAfter,
		IdempotencyKey: key,
	})
	if err != nil {
		return nil, "", err
	}
	return data, id, nil
}

// EncodePoll builds a poll command. now_unix decides which delayed jobs are
// eligible, so the dispatch decision is fixed at propose time.
func EncodePoll() ([]byte, error) {
	return encode(&pb.Command{
		Type:    pb.CommandType_CMD_POLL,
		NowUnix: time.Now().Unix(),
	})
}

// EncodeComplete builds a complete command. attempt is the worker's fencing
// token, passed through as given: Apply decides whether it is current.
func EncodeComplete(id string, attempt int32) ([]byte, error) {
	return encode(&pb.Command{
		Type:    pb.CommandType_CMD_COMPLETE,
		NowUnix: time.Now().Unix(),
		Id:      id,
		Attempt: attempt,
	})
}

// EncodeFail builds a fail command. now_unix becomes the base for the
// exponential backoff deadline; attempt is passed through as for
// EncodeComplete.
func EncodeFail(id string, attempt int32, reason string) ([]byte, error) {
	return encode(&pb.Command{
		Type:    pb.CommandType_CMD_FAIL,
		NowUnix: time.Now().Unix(),
		Id:      id,
		Reason:  reason,
		Attempt: attempt,
	})
}

// EncodeRequeueStale builds one command for a whole watchdog tick. The ids come
// from the leader's local heartbeat map, which followers do not have, so the
// decision is replicated as an explicit list rather than recomputed per node.
func EncodeRequeueStale(ids []string) ([]byte, error) {
	return encode(&pb.Command{
		Type:    pb.CommandType_CMD_REQUEUE_STALE,
		NowUnix: time.Now().Unix(),
		Ids:     ids,
	})
}

func encode(cmd *pb.Command) ([]byte, error) {
	data, err := proto.Marshal(cmd)
	if err != nil {
		return nil, fmt.Errorf("fsm: encode %v command: %w", cmd.Type, err)
	}
	return data, nil
}
