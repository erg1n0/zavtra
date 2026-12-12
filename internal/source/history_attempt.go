package source

import (
	"context"
	"time"
)

// AttemptFacts contains only bounded HTTP facts; it must not contain URLs,
// response bodies, headers, or error strings. Status zero means no response.
type AttemptFacts struct {
	Status    int
	Succeeded bool
	Bytes     int64
	Elapsed   time.Duration
	Class     string
	Reused    bool
}

// AttemptRecorder is an ancillary observer. Implementations report their own
// storage failures; neither method may affect authoritative acquisition.
type AttemptRecorder interface {
	Reserve(ctx context.Context, source, region, endpoint string) (string, error)
	Finish(ctx context.Context, id string, facts AttemptFacts) error
}

// BodyRecorder observes the exact successful endpoint input without affecting
// acquisition. The slice is borrowed and must not be modified.
type BodyRecorder interface {
	CaptureBody(context.Context, string, []byte)
}

func CaptureHistoryBody(ctx context.Context, recorder AttemptRecorder, id string, body []byte, redirected bool) {
	if redirected {
		return
	}
	if observer, ok := recorder.(BodyRecorder); ok {
		observer.CaptureBody(ctx, id, body)
	}
}

type attemptRecorderKey struct{}

func WithAttemptRecorder(ctx context.Context, recorder AttemptRecorder) context.Context {
	return context.WithValue(ctx, attemptRecorderKey{}, recorder)
}

func BeginHistoryAttempt(ctx context.Context, source, region, endpoint string) (AttemptRecorder, string) {
	recorder, _ := ctx.Value(attemptRecorderKey{}).(AttemptRecorder)
	if recorder == nil || ctx.Err() != nil {
		return nil, ""
	}
	id, err := recorder.Reserve(ctx, source, region, endpoint)
	if err != nil || id == "" {
		return nil, ""
	}
	return recorder, id
}
