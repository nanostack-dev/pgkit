package queue

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"
)

// reapedClaim returns a claim the reaper took back and the claim that now holds the
// same job. With one attempt the reaper fails the job, so a replay requeues it.
func reapedClaim(t *testing.T, q *Client, maxAttempts int) (stale, current *Job) {
	t.Helper()
	ctx := context.Background()
	queueName := uniqueQueueName(t)
	stale = enqueueAndClaim(t, q, queueName, maxAttempts)
	ageClaim(t, q, stale.ID, "1 hour")
	if _, err := q.Reap(ctx, ReapParams{VisibilityTimeout: time.Minute, QueueNames: []string{queueName}}); err != nil {
		t.Fatalf("reap: %v", err)
	}
	if maxAttempts == 1 {
		if err := q.ReplayJob(ctx, stale.ID); err != nil {
			t.Fatalf("replay: %v", err)
		}
	}
	current, found, err := q.Claim(ctx, queueName, "next-worker")
	if err != nil || !found || current.ID != stale.ID {
		t.Fatalf("next claim: job=%v found=%v err=%v", current, found, err)
	}
	return stale, current
}

func requireClaimUntouched(t *testing.T, q *Client, current *Job) {
	t.Helper()
	job, err := q.GetJob(context.Background(), current.ID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if job.Status != StatusProcessing || job.ClaimedBy != current.ClaimedBy || job.Claims != current.Claims ||
		job.Attempts != current.Attempts || job.LastError != current.LastError || !job.AvailableAt.Equal(current.AvailableAt) {
		t.Fatalf("the stale claim changed the current one:\n got  %+v\n want %+v", job, current)
	}
	if err := q.Ack(context.Background(), *current); err != nil {
		t.Fatalf("current claim ack: %v", err)
	}
}

func TestAReapedClaimCannotSettleTheNextOne(t *testing.T) {
	q := sharedQueue(t)
	cause := errors.New("late outcome")
	settlements := map[string]func(ctx context.Context, job Job) error{
		"Ack":   func(ctx context.Context, job Job) error { return q.Ack(ctx, job) },
		"Retry": func(ctx context.Context, job Job) error { return q.Retry(ctx, job, 0, cause) },
		"Fail":  func(ctx context.Context, job Job) error { return q.Fail(ctx, job, cause) },
		"AckTx": func(ctx context.Context, job Job) error {
			return inTx(t, q, func(tx *sql.Tx) error { return q.AckTx(ctx, tx, job) })
		},
		"RetryTx": func(ctx context.Context, job Job) error {
			return inTx(t, q, func(tx *sql.Tx) error { return q.RetryTx(ctx, tx, job, 0, cause) })
		},
		"FailTx": func(ctx context.Context, job Job) error {
			return inTx(t, q, func(tx *sql.Tx) error { return q.FailTx(ctx, tx, job, cause) })
		},
	}
	for name, settle := range settlements {
		for _, maxAttempts := range []int{1, 3} {
			t.Run(fmt.Sprintf("%s/max_attempts=%d", name, maxAttempts), func(t *testing.T) {
				stale, current := reapedClaim(t, q, maxAttempts)

				if err := settle(context.Background(), *stale); !errors.Is(err, ErrJobNotFound) {
					t.Fatalf("stale claim %s: expected ErrJobNotFound, got %v", name, err)
				}
				requireClaimUntouched(t, q, current)
			})
		}
	}
}

func TestWorkerDropsTheOutcomeOfALostClaim(t *testing.T) {
	q := sharedQueue(t)
	var failedNotices atomic.Int32
	worker, err := NewWorker(q, NewHandlerRegistry(), WorkerConfig{
		PollInterval:      time.Hour,
		ReapInterval:      time.Hour,
		VisibilityTimeout: time.Minute,
		OnJobFailed:       func(context.Context, Job) { failedNotices.Add(1) },
	})
	if err != nil {
		t.Fatalf("new worker: %v", err)
	}
	outcomes := map[string]error{
		"success":      nil,
		"nonretryable": NonRetryable(errors.New("terminal")),
		"last attempt": errors.New("transient"),
		"retry":        errors.New("transient"),
	}
	for name, handlerErr := range outcomes {
		t.Run(name, func(t *testing.T) {
			maxAttempts := 3
			if name == "last attempt" {
				maxAttempts = 1
			}
			stale, current := reapedClaim(t, q, maxAttempts)

			if outcome := worker.settle(context.Background(), stale, handlerErr); outcome != jobOutcomeLost {
				t.Fatalf("outcome = %q, want %q", outcome, jobOutcomeLost)
			}
			requireClaimUntouched(t, q, current)
		})
	}
	if n := failedNotices.Load(); n != 0 {
		t.Fatalf("OnJobFailed ran %d times for claims the worker no longer held", n)
	}
}
