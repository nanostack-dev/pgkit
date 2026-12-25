package queue

import (
	"context"
	"testing"
	"time"
)

func TestClaimOnAnEmptyQueueOnlyReads(t *testing.T) {
	q := sharedQueue(t)
	queueName := uniqueQueueName(t)

	writesBlocked, err := q.DB().BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer func() { _ = writesBlocked.Rollback() }()
	if _, err := writesBlocked.Exec(`LOCK TABLE pgqueue_jobs IN SHARE MODE`); err != nil {
		t.Fatalf("block writes: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	job, found, err := q.Claim(ctx, queueName, "worker")
	if err != nil {
		t.Fatalf("claim waited for a write lock: %v", err)
	}
	if found || job != nil {
		t.Fatalf("claimed %+v from an empty queue", job)
	}
}
