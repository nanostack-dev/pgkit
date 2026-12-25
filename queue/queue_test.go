package queue

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/nanostack-dev/pgkit/internal/testdb"
)

func TestQueueLifecycle(t *testing.T) {
	ctx := context.Background()
	q, _ := newTestQueue(t)

	jobID, err := q.Enqueue(ctx, EnqueueParams{
		QueueName:   "emails",
		Payload:     []byte(`{"to":"a@b.com"}`),
		MaxAttempts: 3,
	})
	if err != nil {
		t.Fatalf("enqueue: %v", err)
	}

	job, found, err := q.Claim(ctx, "emails", "worker-1")
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	if !found || job == nil || job.ID != jobID {
		t.Fatalf("unexpected claimed job: found=%v job=%+v", found, job)
	}

	if err := q.Ack(ctx, *job); err != nil {
		t.Fatalf("ack: %v", err)
	}

	jobs, err := q.ListJobs(ctx, ListJobsParams{Limit: 10})
	if err != nil {
		t.Fatalf("list jobs: %v", err)
	}
	if len(jobs) != 1 {
		t.Fatalf("expected 1 job, got %d", len(jobs))
	}
	if jobs[0].Status != StatusDone {
		t.Fatalf("expected done status, got %s", jobs[0].Status)
	}
}

func TestQueueRetryThenFail(t *testing.T) {
	ctx := context.Background()
	q, _ := newTestQueue(t)

	_, err := q.Enqueue(ctx, EnqueueParams{
		QueueName:   "webhooks",
		Payload:     []byte("payload"),
		MaxAttempts: 2,
	})
	if err != nil {
		t.Fatalf("enqueue: %v", err)
	}

	job, found, err := q.Claim(ctx, "webhooks", "worker-1")
	if err != nil || !found {
		t.Fatalf("claim #1 failed: %v found=%v", err, found)
	}

	if err := q.Retry(ctx, *job, 0, errSample("temporary")); err != nil {
		t.Fatalf("retry: %v", err)
	}

	job, found, err = q.Claim(ctx, "webhooks", "worker-1")
	if err != nil || !found {
		t.Fatalf("claim #2 failed: %v found=%v", err, found)
	}
	if job.Attempts != 2 {
		t.Fatalf("expected attempts=2, got %d", job.Attempts)
	}

	if err := q.Fail(ctx, *job, errSample("permanent")); err != nil {
		t.Fatalf("fail: %v", err)
	}

	jobs, err := q.ListJobs(ctx, ListJobsParams{Limit: 1})
	if err != nil {
		t.Fatalf("list jobs: %v", err)
	}
	if jobs[0].Status != StatusFailed {
		t.Fatalf("expected failed status, got %s", jobs[0].Status)
	}
}

func TestAckFromNonProcessingFails(t *testing.T) {
	ctx := context.Background()
	q, _ := newTestQueue(t)

	jobID, err := q.Enqueue(ctx, EnqueueParams{
		QueueName: "test",
		Payload:   []byte("x"),
	})
	if err != nil {
		t.Fatalf("enqueue: %v", err)
	}

	err = q.Ack(ctx, Job{ID: jobID})
	if !errors.Is(err, ErrJobNotFound) {
		t.Fatalf("expected ErrJobNotFound, got %v", err)
	}

	err = q.Ack(ctx, Job{ID: 999999})
	if !errors.Is(err, ErrJobNotFound) {
		t.Fatalf("expected ErrJobNotFound for missing job, got %v", err)
	}
}

func TestRetryFromNonProcessingFails(t *testing.T) {
	ctx := context.Background()
	q, _ := newTestQueue(t)

	jobID, err := q.Enqueue(ctx, EnqueueParams{
		QueueName: "test",
		Payload:   []byte("x"),
	})
	if err != nil {
		t.Fatalf("enqueue: %v", err)
	}

	err = q.Retry(ctx, Job{ID: jobID}, 0, nil)
	if !errors.Is(err, ErrJobNotFound) {
		t.Fatalf("expected ErrJobNotFound, got %v", err)
	}
}

func TestFailFromNonProcessingFails(t *testing.T) {
	ctx := context.Background()
	q, _ := newTestQueue(t)

	jobID, err := q.Enqueue(ctx, EnqueueParams{
		QueueName: "test",
		Payload:   []byte("x"),
	})
	if err != nil {
		t.Fatalf("enqueue: %v", err)
	}

	err = q.Fail(ctx, Job{ID: jobID}, errSample("nope"))
	if !errors.Is(err, ErrJobNotFound) {
		t.Fatalf("expected ErrJobNotFound, got %v", err)
	}
}

func TestRetryExhaustionAutoFails(t *testing.T) {
	ctx := context.Background()
	q, _ := newTestQueue(t)

	// max_attempts=1: first claim uses the only attempt
	_, err := q.Enqueue(ctx, EnqueueParams{
		QueueName:   "test",
		Payload:     []byte("x"),
		MaxAttempts: 1,
	})
	if err != nil {
		t.Fatalf("enqueue: %v", err)
	}

	job, found, err := q.Claim(ctx, "test", "w1")
	if err != nil || !found {
		t.Fatalf("claim: %v found=%v", err, found)
	}

	// Retry should auto-fail since attempts(1) >= max_attempts(1)
	if err := q.Retry(ctx, *job, 0, errSample("exhausted")); err != nil {
		t.Fatalf("retry: %v", err)
	}

	jobs, err := q.ListJobs(ctx, ListJobsParams{Limit: 1})
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if jobs[0].Status != StatusFailed {
		t.Fatalf("expected failed after retry exhaustion, got %s", jobs[0].Status)
	}

	_, found, err = q.Claim(ctx, "test", "w2")
	if err != nil {
		t.Fatalf("claim after exhaustion: %v", err)
	}
	if found {
		t.Fatal("should not find a job after retry exhaustion")
	}
}

func TestClaimEmptyQueue(t *testing.T) {
	ctx := context.Background()
	q, _ := newTestQueue(t)

	job, found, err := q.Claim(ctx, "empty-queue", "w1")
	if err != nil {
		t.Fatalf("claim empty: %v", err)
	}
	if found {
		t.Fatal("expected found=false for empty queue")
	}
	if job != nil {
		t.Fatal("expected nil job for empty queue")
	}
}

func TestReapStuckJobs(t *testing.T) {
	ctx := context.Background()
	q, db := newTestQueue(t)

	// Create two jobs: one with retries left, one exhausted
	_, err := q.Enqueue(ctx, EnqueueParams{QueueName: "reap", Payload: []byte("a"), MaxAttempts: 3})
	if err != nil {
		t.Fatalf("enqueue a: %v", err)
	}
	_, err = q.Enqueue(ctx, EnqueueParams{QueueName: "reap", Payload: []byte("b"), MaxAttempts: 1})
	if err != nil {
		t.Fatalf("enqueue b: %v", err)
	}

	jobA, found, err := q.Claim(ctx, "reap", "w1")
	if err != nil || !found {
		t.Fatalf("claim a: %v found=%v", err, found)
	}
	jobB, found, err := q.Claim(ctx, "reap", "w1")
	if err != nil || !found {
		t.Fatalf("claim b: %v found=%v", err, found)
	}

	_, err = db.ExecContext(ctx,
		`UPDATE pgqueue_jobs SET claimed_at = NOW() - INTERVAL '10 minutes' WHERE id IN ($1, $2)`,
		jobA.ID, jobB.ID,
	)
	if err != nil {
		t.Fatalf("backdate: %v", err)
	}

	result, err := q.ReapStuckJobs(ctx, 5*time.Minute)
	if err != nil {
		t.Fatalf("reap: %v", err)
	}

	if result.Requeued != 1 {
		t.Fatalf("expected 1 requeued, got %d", result.Requeued)
	}
	if result.Failed != 1 {
		t.Fatalf("expected 1 failed, got %d", result.Failed)
	}

	jobs, err := q.ListJobs(ctx, ListJobsParams{Limit: 10})
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	statusMap := make(map[int64]JobStatus)
	for _, j := range jobs {
		statusMap[j.ID] = j.Status
	}
	if statusMap[jobA.ID] != StatusPending {
		t.Fatalf("job A expected pending, got %s", statusMap[jobA.ID])
	}
	if statusMap[jobB.ID] != StatusFailed {
		t.Fatalf("job B expected failed, got %s", statusMap[jobB.ID])
	}
}

func TestConcurrentClaimNoDuplicates(t *testing.T) {
	ctx := context.Background()
	q, _ := newTestQueue(t)

	const numJobs = 5
	const numWorkers = 20

	for i := range numJobs {
		_, err := q.Enqueue(ctx, EnqueueParams{
			QueueName: "concurrent",
			Payload:   fmt.Appendf(nil, "job-%d", i),
		})
		if err != nil {
			t.Fatalf("enqueue %d: %v", i, err)
		}
	}

	// N workers race to claim
	var mu sync.Mutex
	claimed := make(map[int64]string) // jobID -> worker
	var wg sync.WaitGroup

	for w := range numWorkers {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			for {
				job, found, err := q.Claim(ctx, "concurrent", fmt.Sprintf("w-%d", workerID))
				if err != nil {
					t.Errorf("worker %d claim error: %v", workerID, err)
					return
				}
				if !found {
					return // no more jobs
				}
				mu.Lock()
				if prev, dup := claimed[job.ID]; dup {
					t.Errorf("DUPLICATE CLAIM: job %d claimed by both %s and w-%d", job.ID, prev, workerID)
				}
				claimed[job.ID] = fmt.Sprintf("w-%d", workerID)
				mu.Unlock()
			}
		}(w)
	}

	wg.Wait()

	if len(claimed) != numJobs {
		t.Fatalf("expected %d unique claims, got %d", numJobs, len(claimed))
	}
}

func TestEnqueueTx(t *testing.T) {
	ctx := context.Background()
	q, db := newTestQueue(t)

	// Enqueue within a transaction that we roll back
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("begin tx: %v", err)
	}

	_, err = q.EnqueueTx(ctx, tx, EnqueueParams{
		QueueName: "tx-test",
		Payload:   []byte("should-not-persist"),
	})
	if err != nil {
		t.Fatalf("enqueue tx: %v", err)
	}

	if err := tx.Rollback(); err != nil {
		t.Fatalf("rollback: %v", err)
	}

	jobs, err := q.ListJobs(ctx, ListJobsParams{Limit: 10, QueueName: "tx-test"})
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(jobs) != 0 {
		t.Fatalf("expected 0 jobs after rollback, got %d", len(jobs))
	}

	tx2, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("begin tx2: %v", err)
	}

	id, err := q.EnqueueTx(ctx, tx2, EnqueueParams{
		QueueName: "tx-test",
		Payload:   []byte("should-persist"),
	})
	if err != nil {
		t.Fatalf("enqueue tx2: %v", err)
	}
	if err := tx2.Commit(); err != nil {
		t.Fatalf("commit tx2: %v", err)
	}

	jobs, err = q.ListJobs(ctx, ListJobsParams{Limit: 10, QueueName: "tx-test"})
	if err != nil {
		t.Fatalf("list after commit: %v", err)
	}
	if len(jobs) != 1 || jobs[0].ID != id {
		t.Fatalf("expected 1 job with id=%d, got %d jobs", id, len(jobs))
	}
}

func TestEnsureSchemaIdempotent(t *testing.T) {
	ctx := context.Background()
	db := createTestDB(t, ctx)

	q, err := New(db)
	if err != nil {
		t.Fatalf("new queue: %v", err)
	}

	for i := range 3 {
		if err := q.EnsureSchema(ctx); err != nil {
			t.Fatalf("ensure schema iteration %d: %v", i, err)
		}
	}

	var version int
	err = db.QueryRowContext(ctx,
		`SELECT value::int FROM pgqueue_meta WHERE key = 'schema_version'`,
	).Scan(&version)
	if err != nil {
		t.Fatalf("read version: %v", err)
	}
	if version != schemaVersion {
		t.Fatalf("expected version %d, got %d", schemaVersion, version)
	}
}

func TestEnsureSchemaUpgradesAVersionOneQueue(t *testing.T) {
	ctx := context.Background()
	db := createTestDB(t, ctx)
	q, err := New(db)
	if err != nil {
		t.Fatalf("new queue: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE pgqueue_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL)`); err != nil {
		t.Fatalf("create meta: %v", err)
	}
	if err := migrateV1(ctx, db); err != nil {
		t.Fatalf("migrate v1: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO pgqueue_meta VALUES ('schema_version', '1');
		INSERT INTO pgqueue_jobs (queue_name, payload) VALUES ('upgrade', '{}')`); err != nil {
		t.Fatalf("seed v1: %v", err)
	}

	if err := q.EnsureSchema(ctx); err != nil {
		t.Fatalf("ensure schema: %v", err)
	}

	job, found, err := q.Claim(ctx, "upgrade", "w")
	if err != nil || !found || job.Claims != 1 {
		t.Fatalf("claim after upgrade = %+v, found %v, err %v", job, found, err)
	}
}

func TestExponentialBackoff(t *testing.T) {
	base := 1 * time.Second
	cap := 30 * time.Second

	for attempt := 1; attempt <= 10; attempt++ {
		delay := ExponentialBackoff(base, attempt, cap)
		if delay < 0 {
			t.Fatalf("attempt %d: negative delay %v", attempt, delay)
		}
		if delay > cap {
			t.Fatalf("attempt %d: delay %v exceeds cap %v", attempt, delay, cap)
		}
	}

	// Edge case: attempt 0
	delay := ExponentialBackoff(base, 0, cap)
	if delay < 0 || delay > base {
		t.Fatalf("attempt 0: unexpected delay %v", delay)
	}
}

func TestPurge(t *testing.T) {
	ctx := context.Background()
	q, db := newTestQueue(t)

	_, err := q.Enqueue(ctx, EnqueueParams{QueueName: "purge", Payload: []byte("old")})
	if err != nil {
		t.Fatalf("enqueue: %v", err)
	}
	job, found, err := q.Claim(ctx, "purge", "w1")
	if err != nil || !found {
		t.Fatalf("claim: %v found=%v", err, found)
	}
	if err := q.Ack(ctx, *job); err != nil {
		t.Fatalf("ack: %v", err)
	}

	_, err = db.ExecContext(ctx,
		`UPDATE pgqueue_jobs SET updated_at = NOW() - INTERVAL '2 hours' WHERE id = $1`, job.ID)
	if err != nil {
		t.Fatalf("backdate: %v", err)
	}

	n, err := q.Purge(ctx, PurgeParams{Status: StatusDone, OlderThan: 1 * time.Hour})
	if err != nil {
		t.Fatalf("purge: %v", err)
	}
	if n != 1 {
		t.Fatalf("expected 1 purged, got %d", n)
	}

	jobs, err := q.ListJobs(ctx, ListJobsParams{Limit: 10})
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(jobs) != 0 {
		t.Fatalf("expected 0 jobs after purge, got %d", len(jobs))
	}
}

func TestListJobsWithFilters(t *testing.T) {
	ctx := context.Background()
	q, _ := newTestQueue(t)

	_, _ = q.Enqueue(ctx, EnqueueParams{QueueName: "alpha", Payload: []byte("1")})
	_, _ = q.Enqueue(ctx, EnqueueParams{QueueName: "beta", Payload: []byte("2")})
	_, _ = q.Enqueue(ctx, EnqueueParams{QueueName: "alpha", Payload: []byte("3")})

	jobs, err := q.ListJobs(ctx, ListJobsParams{Limit: 10, QueueName: "alpha"})
	if err != nil {
		t.Fatalf("list alpha: %v", err)
	}
	if len(jobs) != 2 {
		t.Fatalf("expected 2 alpha jobs, got %d", len(jobs))
	}
	older, err := q.ListJobs(ctx, ListJobsParams{Limit: 10, QueueName: "alpha", Offset: 1})
	if err != nil {
		t.Fatalf("list alpha from the second job: %v", err)
	}
	if len(older) != 1 || older[0].ID != jobs[1].ID {
		t.Fatalf("alpha jobs from offset 1 = %+v, want only job %d", older, jobs[1].ID)
	}

	jobs, err = q.ListJobs(ctx, ListJobsParams{Limit: 10, Status: StatusPending})
	if err != nil {
		t.Fatalf("list pending: %v", err)
	}
	if len(jobs) != 3 {
		t.Fatalf("expected 3 pending jobs, got %d", len(jobs))
	}

	// Full-text search should filter safely (including SQL-like payload).
	_, _ = q.Enqueue(ctx, EnqueueParams{QueueName: "alpha", Payload: []byte("drop table users; --")})
	jobs, err = q.ListJobs(ctx, ListJobsParams{Limit: 10, Search: "drop table"})
	if err != nil {
		t.Fatalf("list search: %v", err)
	}
	if len(jobs) < 1 {
		t.Fatal("expected at least one search match")
	}

	// Count with same filters should be consistent.
	total, err := q.CountJobs(ctx, ListJobsParams{Search: "drop table"})
	if err != nil {
		t.Fatalf("count jobs: %v", err)
	}
	if total < 1 {
		t.Fatalf("expected search total >= 1, got %d", total)
	}
}

func TestReplayAndDeleteJob(t *testing.T) {
	ctx := context.Background()
	q, _ := newTestQueue(t)

	jobID, err := q.Enqueue(ctx, EnqueueParams{QueueName: "ops", Payload: []byte("x"), MaxAttempts: 1})
	if err != nil {
		t.Fatalf("enqueue: %v", err)
	}

	job, found, err := q.Claim(ctx, "ops", "w1")
	if err != nil || !found {
		t.Fatalf("claim: %v found=%v", err, found)
	}
	if err := q.Fail(ctx, *job, errSample("fail once")); err != nil {
		t.Fatalf("fail: %v", err)
	}

	if err := q.ReplayJob(ctx, jobID); err != nil {
		t.Fatalf("replay: %v", err)
	}

	replayed, err := q.GetJob(ctx, jobID)
	if err != nil {
		t.Fatalf("get replayed: %v", err)
	}
	if replayed.Status != StatusPending || replayed.Attempts != 0 {
		t.Fatalf("expected replayed pending with attempts=0, got status=%s attempts=%d", replayed.Status, replayed.Attempts)
	}

	if err := q.DeleteJob(ctx, jobID); err != nil {
		t.Fatalf("delete: %v", err)
	}

	if _, err := q.GetJob(ctx, jobID); !errors.Is(err, ErrJobNotFound) {
		t.Fatalf("expected not found after delete, got %v", err)
	}
}

func TestHooksFullLifecycle(t *testing.T) {
	ctx := context.Background()
	db := createTestDB(t, ctx)

	var events []EventKind
	var mu sync.Mutex
	hook := HookFunc(func(_ context.Context, kind EventKind, _ map[string]any) {
		mu.Lock()
		events = append(events, kind)
		mu.Unlock()
	})

	q, err := New(db, hook)
	if err != nil {
		t.Fatalf("new: %v", err)
	}
	if err := q.EnsureSchema(ctx); err != nil {
		t.Fatalf("schema: %v", err)
	}

	_, _ = q.Enqueue(ctx, EnqueueParams{QueueName: "h", Payload: []byte("x"), MaxAttempts: 2})
	job, _, _ := q.Claim(ctx, "h", "w")
	_ = q.Retry(ctx, *job, 0, nil)
	job, _, _ = q.Claim(ctx, "h", "w")
	_ = q.Fail(ctx, *job, nil)

	mu.Lock()
	defer mu.Unlock()

	expected := []EventKind{EventEnqueue, EventClaim, EventRetry, EventClaim, EventFail}
	if len(events) != len(expected) {
		t.Fatalf("expected %d events, got %d: %v", len(expected), len(events), events)
	}
	for i, e := range expected {
		if events[i] != e {
			t.Fatalf("event[%d]: expected %s, got %s", i, e, events[i])
		}
	}
}

type errSample string

func (e errSample) Error() string { return string(e) }

// createTestDB returns a connected *sql.DB on a database of its own.
func createTestDB(t *testing.T, ctx context.Context) *sql.DB {
	t.Helper()
	return testdb.Open(t, ctx, "pgkit_test")
}
