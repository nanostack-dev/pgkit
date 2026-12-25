package workflow

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/nanostack-dev/pgkit/queue"
)

func TestBuildRefusesAWorkerWithoutWorkflows(t *testing.T) {
	h := newHarness(t)
	_, err := h.client.Worker("empty").Build()
	requireErrorIs(t, err, ErrNoWorkflows)
}

func TestBuildRefusesTheSameWorkflowVersionTwice(t *testing.T) {
	h := newHarness(t)
	a := Define("twice", func(wf *Context, _ struct{}) (int, error) { return 1, nil })
	b := Define("twice", func(wf *Context, _ struct{}) (int, error) { return 2, nil })
	_, err := h.client.Worker("dup").Workflows(a, b).Build()
	requireErrorIs(t, err, ErrDuplicateWorkflow)
}

func TestBuildRefusesANegativeSetting(t *testing.T) {
	h := newHarness(t)
	flow := Define("tuned", func(wf *Context, _ struct{}) (int, error) { return 1, nil })
	for _, config := range []WorkerConfig{{Concurrency: -1}, {VisibilityTimeout: -time.Second}, {ReapInterval: -time.Second}} {
		if _, err := h.client.Worker("bad").Workflows(flow).Tune(config).Build(); !errors.Is(err, ErrInvalidWorkerConfig) {
			t.Fatalf("config %+v: expected ErrInvalidWorkerConfig, got %v", config, err)
		}
	}
}

func TestAWorkerRunsAtMostOnceAtATime(t *testing.T) {
	h := newHarness(t)
	flow := Define("solo", func(wf *Context, _ struct{}) (int, error) { return 1, nil })
	worker, err := h.client.Worker("solo").Workflows(flow).Pickup(testPickup).Build()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(h.ctx)
	done := make(chan error, 1)
	go func() { done <- worker.Run(ctx) }()
	<-worker.Ready()

	requireErrorIs(t, worker.Run(ctx), queue.ErrWorkerRunning)
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestBuilderMethodsReturnIndependentCopies(t *testing.T) {
	h := newHarness(t)
	a := Define("copy-a", func(wf *Context, _ struct{}) (int, error) { return 1, nil })
	b := Define("copy-b", func(wf *Context, _ struct{}) (int, error) { return 2, nil })
	base := h.client.Worker("base").Workflows(a)
	_ = base.Workflows(b)

	if len(base.workflows) != 1 {
		t.Fatalf("extending a builder changed its base: %d workflows", len(base.workflows))
	}
}

func TestRunsStayWithTheVersionTheyStartedWith(t *testing.T) {
	h := newHarness(t)
	v1 := Define("versioned", func(wf *Context, _ struct{}) (string, error) { return "v1", nil }, Version(1))
	v2 := Define("versioned", func(wf *Context, _ struct{}) (string, error) { return "v2", nil }, Version(2))
	old := mustStart(h, v1, struct{}{})
	current := mustStart(h, v2, struct{}{})

	h.startWorkerWith(workerOptions{id: "v2-only"}, v2)
	if got := mustResult(h, current); got != "v2" {
		t.Fatalf("result = %q", got)
	}
	time.Sleep(300 * time.Millisecond)
	if status := h.run(old.ID).Status; status != RunPending {
		t.Fatalf("a v2 worker touched a v1 run: %s", status)
	}

	h.startWorkerWith(workerOptions{id: "v1-drain"}, v1)
	if got := mustResult(h, old); got != "v1" {
		t.Fatalf("result = %q", got)
	}
	if h.run(old.ID).Version != 1 || h.run(current.ID).Version != 2 {
		t.Fatal("runs do not record their version")
	}
}

func TestOneWorkerCanListSeveralVersions(t *testing.T) {
	h := newHarness(t)
	v1 := Define("multi-version", func(wf *Context, _ struct{}) (string, error) { return "v1", nil })
	v2 := Define("multi-version", func(wf *Context, _ struct{}) (string, error) { return "v2", nil }, Version(2))
	h.startWorker(v1, v2)

	if mustResult(h, mustStart(h, v1, struct{}{})) != "v1" || mustResult(h, mustStart(h, v2, struct{}{})) != "v2" {
		t.Fatal("a worker listing two versions mixed them up")
	}
}

func TestConcurrencyExecutesSeveralRunsAtOnce(t *testing.T) {
	h := newHarness(t)
	const runs = 3
	var arrived sync.WaitGroup
	arrived.Add(runs)
	allArrived := make(chan struct{})
	go func() { arrived.Wait(); close(allArrived) }()
	flow := Define("rendezvous", func(wf *Context, _ struct{}) (bool, error) {
		return wf.Step("meet", func(ctx context.Context) (bool, error) {
			arrived.Done()
			select {
			case <-allArrived:
				return true, nil
			case <-ctx.Done():
				return false, ctx.Err()
			}
		}, NoRetry)
	})
	h.startWorkerWith(workerOptions{config: WorkerConfig{Concurrency: runs}}, flow)

	var started []Run[bool]
	for range runs {
		started = append(started, mustStart(h, flow, struct{}{}))
	}
	for _, run := range started {
		if !mustResult(h, run) {
			t.Fatal("runs did not execute concurrently")
		}
	}
}

func TestEveryStepRunsExactlyOnceAcrossCompetingWorkers(t *testing.T) {
	h := newHarness(t)
	calls := newCounter()
	flow := Define("contended", func(wf *Context, n int) (int, error) {
		total := 0
		for i := range 3 {
			value, err := wf.Step("part", func(context.Context) (int, error) {
				calls.add(fmt.Sprintf("%d/%d", n, i))
				return n + i, nil
			})
			if err != nil {
				return 0, err
			}
			total += value
		}
		return total, nil
	})
	for worker := range 3 {
		h.startWorkerWith(workerOptions{id: fmt.Sprint("competitor-", worker), config: WorkerConfig{Concurrency: 4}}, flow)
	}

	var runs []Run[int]
	for n := range 30 {
		runs = append(runs, mustStart(h, flow, n))
	}
	for n, run := range runs {
		if got := mustResult(h, run); got != 3*n+3 {
			t.Fatalf("run %d = %d", n, got)
		}
	}
	for n := range 30 {
		for i := range 3 {
			if got := calls.get(fmt.Sprintf("%d/%d", n, i)); got != 1 {
				t.Fatalf("step %d/%d ran %d times", n, i, got)
			}
		}
	}
}

func TestHeartbeatsKeepALongStepOnItsWorker(t *testing.T) {
	h := newHarness(t)
	long := newGate()
	calls := newCounter()
	flow := Define("marathon", func(wf *Context, _ struct{}) (string, error) {
		return wf.Step("long", func(ctx context.Context) (string, error) {
			calls.add("long")
			return "finished", long.wait(ctx)
		}, NoRetry)
	})
	h.startWorkerWith(workerOptions{config: WorkerConfig{VisibilityTimeout: 600 * time.Millisecond, ReapInterval: time.Hour}}, flow)
	run := mustStart(h, flow, struct{}{})
	long.awaitReached(t)
	h.exec(`UPDATE pgqueue_jobs SET claimed_at = NOW() - interval '1 hour' WHERE id = (SELECT job_id FROM pgworkflow_runs WHERE id = $1)`, run.ID)

	h.eventually("a heartbeat renews the claim", func() bool {
		return h.queryInt(`SELECT count(*) FROM pgqueue_jobs WHERE id = (SELECT job_id FROM pgworkflow_runs WHERE id = $1) AND claimed_at > NOW() - interval '1 minute'`, run.ID) == 1
	})
	reaped, err := h.queue.Reap(h.ctx, queue.ReapParams{VisibilityTimeout: 30 * time.Second, QueueNames: []string{flow.definition.queueName()}})
	if err != nil || reaped.Requeued+reaped.Failed != 0 {
		t.Fatalf("reap = %+v, err = %v, want the renewed claim spared", reaped, err)
	}
	long.release()

	if got := mustResult(h, run); got != "finished" {
		t.Fatalf("result = %q", got)
	}
	if calls.get("long") != 1 {
		t.Fatalf("the long step ran %d times", calls.get("long"))
	}
}

func TestAnActivationThatLostItsClaimStops(t *testing.T) {
	h := newHarness(t)
	reached := newGate()
	causes := make(chan error, 1)
	flow := Define("dispossessed", func(wf *Context, _ struct{}) (string, error) {
		return wf.Step("long", func(ctx context.Context) (string, error) {
			err := reached.wait(ctx)
			causes <- context.Cause(ctx)
			return "", err
		}, NoRetry)
	})
	h.startWorkerWith(workerOptions{config: WorkerConfig{VisibilityTimeout: 150 * time.Millisecond, ReapInterval: time.Hour}}, flow)
	run := mustStart(h, flow, struct{}{})
	reached.awaitReached(t)

	h.exec(`UPDATE pgqueue_jobs SET claims = claims + 1 WHERE id = (SELECT job_id FROM pgworkflow_runs WHERE id = $1)`, run.ID)

	select {
	case cause := <-causes:
		requireErrorIs(t, cause, errLeaseLost)
	case <-time.After(10 * time.Second):
		t.Fatal("the step kept running after its claim was lost")
	}
	if h.run(run.ID).Status == RunFailed {
		t.Fatal("an activation without its claim failed the run")
	}
}

func TestAStaleActivationCannotWriteCheckpoints(t *testing.T) {
	h := newHarness(t)
	flow := Define("fenced", func(wf *Context, _ struct{}) (int, error) { return 1, nil })
	run := mustStart(h, flow, struct{}{})
	job := claimRunJob(t, h, flow, run.ID)
	record := func(act *activation, name string) error {
		return act.checkpointWrite(func(ctx context.Context, tx *sql.Tx) error {
			_, err := tx.ExecContext(ctx, `INSERT INTO pgworkflow_steps (run_id, name, kind, status) VALUES ($1, $2, 'sleep', 'succeeded')`, run.ID, name)
			return err
		})
	}

	stale := beginTestActivation(t, h, flow, job, run.ID)
	current := beginTestActivation(t, h, flow, job, run.ID)

	requireErrorIs(t, record(stale, "from-stale"), ErrSuspended)
	if reason, _ := stale.stopState(); reason != leaseLost {
		t.Fatalf("stale activation stopped for reason %d", reason)
	}
	if err := record(current, "from-current"); err != nil {
		t.Fatalf("current activation: %v", err)
	}
	if h.queryInt(`SELECT count(*) FROM pgworkflow_steps WHERE run_id = $1 AND name = 'from-stale'`, run.ID) != 0 {
		t.Fatal("the stale activation wrote a checkpoint")
	}
	if h.queryInt(`SELECT count(*) FROM pgworkflow_steps WHERE run_id = $1 AND name = 'from-current'`, run.ID) != 1 {
		t.Fatal("the current activation's checkpoint is missing")
	}
}

func TestAWorkerWhoseClaimWasTakenBackCannotStartTheRun(t *testing.T) {
	h := newHarness(t)
	flow := Define("reclaimed", func(wf *Context, _ struct{}) (int, error) { return 1, nil })
	run := mustStart(h, flow, struct{}{})
	stale := claimRunJob(t, h, flow, run.ID)
	h.exec(`UPDATE pgqueue_jobs SET claimed_at = NOW() - interval '1 hour' WHERE id = $1`, stale.ID)
	if _, err := h.queue.Reap(h.ctx, queue.ReapParams{VisibilityTimeout: time.Minute, QueueNames: []string{flow.definition.queueName()}}); err != nil {
		t.Fatal(err)
	}
	current := claimRunJob(t, h, flow, run.ID)
	holder := beginTestActivation(t, h, flow, current, run.ID)
	lease := h.lease(run.ID)

	act, err := h.client.beginActivation(h.ctx, flow.definition, WorkerConfig{}.withDefaults(), stale, run.ID)

	if err != nil || act != nil {
		t.Fatalf("a stale claim began an activation: act=%v err=%v", act, err)
	}
	if h.lease(run.ID) != lease {
		t.Fatal("a stale claim bumped the lease")
	}
	if job, _ := h.queue.GetJob(h.ctx, current.ID); job.Status != queue.StatusProcessing {
		t.Fatalf("a stale claim settled the current claim: %s", job.Status)
	}
	if err := holder.checkpointWrite(func(context.Context, *sql.Tx) error { return nil }); err != nil {
		t.Fatalf("the current holder lost the run: %v", err)
	}
}

func TestARunWhoseJobWasDeletedFails(t *testing.T) {
	h := newHarness(t)
	flow := approvalFlow("orphan", Forever)
	failed := make(chan RunInfo, 1)
	h.startWorkerWith(workerOptions{config: WorkerConfig{ReapInterval: 50 * time.Millisecond, OnRunFailed: func(_ context.Context, run RunInfo) {
		failed <- run
	}}}, flow)
	run := mustStart(h, flow, struct{}{})
	h.waitForStatus(run.ID, RunWaiting)

	h.exec(`DELETE FROM pgqueue_jobs WHERE id = (SELECT job_id FROM pgworkflow_runs WHERE id = $1)`, run.ID)

	if runErr := mustFail(h, run); runErr.Message != "the run's job was deleted" {
		t.Fatalf("message = %q", runErr.Message)
	}
	select {
	case info := <-failed:
		if info.ID != run.ID {
			t.Fatalf("OnRunFailed got %s", info.ID)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("OnRunFailed was not called for a reconciled run")
	}
}

// The trigger removes a run as soon as it fails, so the read that follows the
// commit cannot find it.
const deleteFailedRuns = `
CREATE FUNCTION delete_failed_run() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    DELETE FROM pgworkflow_runs WHERE id = NEW.id;
    RETURN NULL;
END $$;
CREATE TRIGGER delete_failed_run AFTER UPDATE ON pgworkflow_runs
FOR EACH ROW WHEN (NEW.status = 'failed') EXECUTE FUNCTION delete_failed_run()`

func TestAFailedRunThatCannotBeReadIsLogged(t *testing.T) {
	const message = "workflow run failed, but OnRunFailed was not called"
	for name, fail := range map[string]func(h *harness, config WorkerConfig){
		"executed": func(h *harness, config WorkerConfig) {
			flow := Define("unreadable", func(*Context, struct{}) (int, error) { return 0, errors.New("refused") })
			h.startWorkerWith(workerOptions{config: config}, flow)
			mustStart(h, flow, struct{}{})
		},
		"orphaned": func(h *harness, config WorkerConfig) {
			mustStart(h, approvalFlow("unreadable", Forever), struct{}{})
			h.exec(`DELETE FROM pgqueue_jobs`)
			if err := h.client.failOrphanedRuns(h.ctx, config.OnRunFailed); err != nil {
				t.Fatal(err)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			logs := &recordingLogger{}
			h.client.SetLogger(logs)
			h.exec(deleteFailedRuns)

			fail(h, WorkerConfig{OnRunFailed: func(_ context.Context, run RunInfo) {
				t.Errorf("OnRunFailed got a run that cannot be read: %+v", run)
			}})

			deadline := time.Now().Add(10 * time.Second)
			for !logs.has(message) {
				if time.Now().After(deadline) {
					t.Fatalf("logs = %v, want %q", logs.messages(), message)
				}
				time.Sleep(20 * time.Millisecond)
			}
		})
	}
}

func TestFailingOrphanedRunsReportsAnInterruptedRead(t *testing.T) {
	t.Parallel()
	url := newDatabase(t)
	h := newHarnessOn(t, openPGX(t, url+"&enable_hashjoin=off&enable_mergejoin=off"), url)
	flow := approvalFlow("interrupted", Forever)
	readable := mustStart(h, flow, struct{}{})
	unreadable := mustStart(h, flow, struct{}{})
	h.exec(`DELETE FROM pgqueue_jobs`)
	h.exec(`UPDATE pgworkflow_runs SET created_at = NOW() + INTERVAL '1 hour' WHERE id = $1`, unreadable.ID)
	h.exec(`
CREATE FUNCTION fail_if(unreadable BOOLEAN, id TEXT) RETURNS TEXT LANGUAGE plpgsql IMMUTABLE AS $$
BEGIN
    IF unreadable AND current_query() LIKE '%LIMIT 100%' THEN RAISE EXCEPTION 'read interrupted'; END IF;
    RETURN id;
END $$`)
	h.exec(`ALTER TABLE pgworkflow_runs RENAME TO stored_runs`)
	h.exec(`
CREATE VIEW pgworkflow_runs AS
SELECT fail_if(created_at > NOW(), id) AS id, workflow, version, key, status, input, output, error, timed_out,
       parent_run_id, parent_step, job_id, lease, deadline_at, wake_at, created_at, started_at, completed_at, updated_at
FROM stored_runs`)

	var reported []string
	err := h.client.failOrphanedRuns(h.ctx, func(_ context.Context, run RunInfo) { reported = append(reported, run.ID) })
	if err == nil || !strings.Contains(err.Error(), "read interrupted") {
		t.Fatalf("err = %v, want the read error (readable run %s, reported %v)", err, readable.ID, reported)
	}
}

func claimRunJob(t *testing.T, h *harness, def Definition, runID string) queue.Job {
	t.Helper()
	job, found, err := h.queue.Claim(h.ctx, def.definitionOf().queueName(), "manual")
	if err != nil || !found {
		t.Fatalf("claim: found=%v err=%v", found, err)
	}
	return *job
}

func beginTestActivation(t *testing.T, h *harness, def Definition, job queue.Job, runID string) *activation {
	t.Helper()
	act, err := h.client.beginActivation(h.ctx, def.definitionOf(), WorkerConfig{}.withDefaults(), job, runID)
	if err != nil || act == nil {
		t.Fatalf("begin activation: %v", err)
	}
	return act
}

func TestStoppingAWorkerHandsItsRunsToAnotherWithoutCountingAnAttempt(t *testing.T) {
	h := newHarness(t)
	firstAttempt := newGate()
	calls := newCounter()
	flow := Define("handed-over", func(wf *Context, _ struct{}) (string, error) {
		return wf.Step("work", func(ctx context.Context) (string, error) {
			if calls.add("work") == 1 {
				return "", firstAttempt.wait(ctx)
			}
			return "finished elsewhere", nil
		}, NoRetry)
	})
	stopFirst := h.startWorkerWith(workerOptions{id: "leaving"}, flow)
	run := mustStart(h, flow, struct{}{})
	firstAttempt.awaitReached(t)

	stopFirst()
	h.startWorkerWith(workerOptions{id: "arriving", pickup: notifiedOnly}, flow)

	if got := mustResult(h, run); got != "finished elsewhere" {
		t.Fatalf("result = %q", got)
	}
	if step := h.step(run.ID, "work"); step.Attempts != 1 {
		t.Fatalf("the interrupted attempt was counted: %+v", step)
	}
}

func TestAWorkerFallsBackToPollingWithoutNotifications(t *testing.T) {
	t.Parallel()
	url := newDatabase(t)
	db := openWithoutNotifications(t, url)
	h := newHarnessOn(t, db, url)
	flow := approvalFlow("polled", Forever)
	worker, err := h.client.Worker("poller").Workflows(flow).Build()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(h.ctx)
	defer cancel()
	go func() { _ = worker.Run(ctx) }()
	run := mustStart(h, flow, struct{}{})
	h.waitForStatus(run.ID, RunWaiting)

	if err := h.client.Signal(h.ctx, run.ID, approved, approval{By: "poll"}); err != nil {
		t.Fatal(err)
	}

	if got := mustResult(h, run); got != "approved by poll" {
		t.Fatalf("result = %q", got)
	}
}

func TestListenOnGivesAnotherDriverNotifications(t *testing.T) {
	t.Parallel()
	url := newDatabase(t)
	db := openWithoutNotifications(t, url)
	h := newHarnessOn(t, db, url)
	if err := h.queue.ListenOn(url); err != nil {
		t.Fatal(err)
	}
	flow := approvalFlow("listened", Forever)
	h.startWorkerWith(workerOptions{pickup: notifiedOnly}, flow)
	run := mustStart(h, flow, struct{}{})
	h.waitForStatus(run.ID, RunWaiting)

	if err := h.client.Signal(h.ctx, run.ID, approved, approval{By: "listener"}); err != nil {
		t.Fatal(err)
	}

	if got := mustResult(h, run); got != "approved by listener" {
		t.Fatalf("result = %q", got)
	}
}

// foreignDriver hides the pgx stdlib driver from database/sql, as lib/pq or an
// instrumentation wrapper would, while the connections still work.
type foreignDriver struct{ driver.Driver }

type foreignConnector struct{ driver.Connector }

func (foreignConnector) Driver() driver.Driver { return foreignDriver{} }

func openWithoutNotifications(t *testing.T, url string) *sql.DB {
	t.Helper()
	config, err := pgx.ParseConfig(url)
	if err != nil {
		t.Fatal(err)
	}
	db := sql.OpenDB(foreignConnector{stdlib.GetConnector(*config)})
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func TestReadyClosesOnceEverySlotIsReady(t *testing.T) {
	h := newHarness(t)
	flow := Define("ready", func(wf *Context, _ struct{}) (int, error) { return 1, nil })
	worker, err := h.client.Worker("ready").Workflows(flow).Pickup(notifiedOnly).Tune(WorkerConfig{Concurrency: 3}).Build()
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-worker.Ready():
		t.Fatal("ready before running")
	default:
	}
	ctx, cancel := context.WithCancel(h.ctx)
	defer cancel()
	go func() { _ = worker.Run(ctx) }()
	select {
	case <-worker.Ready():
	case <-time.After(10 * time.Second):
		t.Fatal("never ready")
	}

	if got := mustResult(h, mustStart(h, flow, struct{}{})); got != 1 {
		t.Fatal("a ready notified-only worker missed a new run")
	}
}

func TestAMalformedRunJobFailsWithoutRetry(t *testing.T) {
	h := newHarness(t)
	flow := Define("malformed", func(wf *Context, _ struct{}) (int, error) { return 1, nil })
	id, err := h.queue.Enqueue(h.ctx, queue.EnqueueParams{QueueName: flow.definition.queueName(), Payload: []byte(`{"nope":1}`)})
	if err != nil {
		t.Fatal(err)
	}
	h.startWorker(flow)

	h.eventually("the job fails", func() bool {
		job, err := h.queue.GetJob(h.ctx, id)
		return err == nil && job.Status == queue.StatusFailed && job.Attempts == 1
	})
}

func TestAJobOfAFinishedRunIsSettledWithoutExecuting(t *testing.T) {
	h := newHarness(t)
	calls := atomic.Int32{}
	flow := Define("stale-job", func(wf *Context, _ struct{}) (int, error) { return int(calls.Add(1)), nil })
	h.startWorker(flow)
	run := mustStart(h, flow, struct{}{})
	mustResult(h, run)

	id, err := h.queue.Enqueue(h.ctx, queue.EnqueueParams{QueueName: flow.definition.queueName(), Payload: fmt.Appendf(nil, `{"run_id":%q}`, run.ID)})
	if err != nil {
		t.Fatal(err)
	}

	h.eventually("the stale job is settled", func() bool {
		job, err := h.queue.GetJob(h.ctx, id)
		return err == nil && job.Status == queue.StatusDone
	})
	if calls.Load() != 1 {
		t.Fatal("a stale job executed the run again")
	}
}

func TestSetLoggerReceivesRuntimeEvents(t *testing.T) {
	h := newHarness(t)
	logs := &recordingLogger{}
	h.client.SetLogger(logs)
	flow := Define("logged", func(wf *Context, _ struct{}) (int, error) {
		return wf.Step("explode", func(context.Context) (int, error) { panic("kaboom") }, NoRetry)
	})
	h.startWorker(flow)

	_, _ = result(h, mustStart(h, flow, struct{}{}))

	if !logs.has("workflow step panicked") {
		t.Fatalf("logs = %v", logs.messages())
	}
	h.client.SetLogger(nil)
}

type recordingLogger struct {
	mu   sync.Mutex
	logs []string
}

func (l *recordingLogger) record(msg string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.logs = append(l.logs, msg)
}

func (l *recordingLogger) messages() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.logs...)
}

func (l *recordingLogger) has(msg string) bool {
	return slices.Contains(l.messages(), msg)
}

func (l *recordingLogger) Debug(_ context.Context, msg string, _ map[string]any) { l.record(msg) }
func (l *recordingLogger) Info(_ context.Context, msg string, _ map[string]any)  { l.record(msg) }
func (l *recordingLogger) Warn(_ context.Context, msg string, _ map[string]any)  { l.record(msg) }
func (l *recordingLogger) Error(_ context.Context, msg string, _ map[string]any) { l.record(msg) }
