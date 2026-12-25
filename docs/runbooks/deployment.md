# Publish and upgrade consumers

pgkit deploys through versioned Go module dependencies in consuming applications. This repository has no production service to restart.

1. Review API, payload and schema compatibility and run the checks in [testing](../development/testing.md). Coordinate schema or behavior changes with affected consumers.
2. Merge the approved change. The [Release Patch workflow](../../.github/workflows/release-patch.yml) creates the next patch tag on every push to `main`; it does not wait for CI. Check the CI result and confirm the tag's commit before recommending it to a consumer.
3. In each consumer, update to the reviewed immutable version with `go get github.com/nanostack-dev/pgkit@vX.Y.Z`, then `go mod tidy`. Review `go.mod` and `go.sum`.
4. Run that consumer's affected integration tests and normal release gates. Deploy through its own runbook; verify job processing, scheduling and workflow progress using the consumer's permitted observability.

The queue's `EnsureSchema` migrates `pgqueue_jobs` to schema version 4: version 2 adds the `claims` column (a metadata-only `ADD COLUMN ... DEFAULT 0`), version 3 the nullable `trace_context JSONB` column (metadata-only, no default), version 4 the `idx_pgqueue_finished` index. Version 4 builds the index without `CONCURRENTLY`, so it blocks writes to `pgqueue_jobs` while it runs: about a second for a few hundred thousand jobs. On a much larger table, create the index `CONCURRENTLY` by hand before the upgrade; `IF NOT EXISTS` then skips it. Run it before new code enqueues or claims jobs, as `fx/queue` does on start; older producers and workers keep working against the new columns during a rolling deploy, and jobs they enqueue keep a `NULL` trace context and start their own trace. Replicas may start at the same time: `EnsureSchema`, of `queue` and of `workflow`, waits on an advisory lock while another replica migrates, and each queue migration commits on its own.

`Ack`, `AckTx`, `Retry`, `RetryTx`, `Fail` and `FailTx` take the claimed `Job` instead of its ID, so they settle only the claim that ran the job. A consumer that calls them directly no longer compiles until it passes the `Job` its handler received (a `Job{ID: id}` has claim number 0 and never matches a claimed job). This changes no schema: the `claims` column exists since schema version 2. Consumers that only register handlers on `Worker` need just the version bump.

The server-rendered `queue.Dashboard` is gone, with `queue.ListAdvisoryLocks` and the `snapshot`, `queue/summary` and `queue/locks` admin routes. A consumer that mounted it serves `adminui` instead, which reads the same `PGKIT_DASHBOARD_TOKEN`; its `overview` and `locks` routes return the same data.

Retention is opt-in. When a consumer turns it on, the first purge deletes the whole backlog of expired jobs in batches: expect a burst of deletes and WAL, then autovacuum on `pgqueue_jobs`. Turn it on in dev first and compare the table's size and sequential-scan rate before and after.

Consumers upgrading from the DAG workflow package port their definitions as described in [upgrading from the DAG package](../../workflow/README.md#upgrading-from-the-dag-package). The new runtime creates `pgworkflow_*` tables and never reads the old ones; drain or abandon old runs before dropping them.

Check release provenance with `git rev-parse vX.Y.Z^{commit}` and the associated CI run. A tag existing is insufficient evidence that consumers have upgraded or that their deployments are healthy. Keep existing tags immutable; publish fixes as a new version.
