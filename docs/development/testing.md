# Testing

Run commands from the Go module root. [CI](../../.github/workflows/ci.yml) runs the configured golangci-lint plus the full race-enabled suite with a ten-minute timeout.

```sh
golangci-lint run
go test -race -count=1 -timeout 10m ./...
go build ./...
```

Select affected packages for iteration: `go test -race -count=1 ./queue ./workflow`, `./pglock`, `./pgcron` or `./adminui`. The lock, queue, scheduling, workflow and admin tests use real PostgreSQL through testcontainers; fake database tests are insufficient evidence for locking and concurrent state changes.

For frontend changes, run `check`, `lint` and `build` from [setup](setup.md), regenerate embedded assets, then test `./adminui` and the playground. Review the changed screens with the worst-case fixtures (`?data=worst` in `pnpm dev`) and against the playground at phone (390 px), tablet (820 px) and desktop widths in light and dark themes, including keyboard navigation and replay, delete, enqueue, retry and cancel. Verify dashboard auth, mutation disabling and CSRF when touching those paths; API changes need `./adminui` tests against PostgreSQL. Queue changes must cover transitions, retries, claim exclusivity, claim fencing and restart recovery.

## Workflow suite

The workflow tests share one PostgreSQL container per test binary and clone a fresh database from a migrated template for each test ([main_test.go](../../workflow/main_test.go)), so tests run in parallel and notifications stay isolated. Helpers start workers, await results, dump a stuck run's state on failure and fast-forward parked runs past their sleeps and timeouts.

- One test: `go test -race -count=1 -run TestReceiveTimesOut ./workflow`.
- `TestManyRunsUnderContention` drives every operation on competing workers and stops one mid-flight; `-short` skips it. After runtime changes, repeat it: `go test -race -count=20 -run ManyRuns ./workflow`.
- `TestEveryOperationWorksOnLibPQ` runs a full scenario on lib/pq; keep SQL parameters driver-neutral (no array parameters, JSONB passed as text).
- Workflow changes must keep checkpoints compatible with stored runs, the fencing of every write, and the park re-check that prevents lost wakeups.

Timing-sensitive tests keep margins of several heartbeats: on a loaded machine a sub-second visibility timeout lets the reaper take over a run whose heartbeats are merely late.

Documentation-only changes need local link checks and `git diff --check`; they do not require creating runtime tests. Report skipped database checks separately from passing ones.

`internal/testdb` starts one disposable PostgreSQL server per test binary, on first
use, with `fsync` and `synchronous_commit` off. `testdb.Open` gives each lock, queue,
worker, schedule and admin API test an empty database on it and drops that database,
with any connection left, when the test ends. A package that uses it calls
`testdb.Main` from its `TestMain`, which stops the server. Advisory locks and
notifications are per database; `pg_stat_activity` and `pg_locks` cover the whole
server, so a test that reads them filters on `current_database()`. Workflow tests keep
their own server and a migrated template, for parallel isolation.
