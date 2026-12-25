package queue

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/nanostack-dev/pgkit/internal/testdb"
)

var shared struct {
	once sync.Once
	db   *sql.DB
	err  error
}

func TestMain(m *testing.M) {
	os.Exit(testdb.Main(m))
}

// sharedQueue returns a client on one database shared by the tests that use it. Such tests isolate themselves with unique queue names.
func sharedQueue(t *testing.T) *Client {
	t.Helper()
	ctx := context.Background()
	shared.once.Do(func() {
		connString, _, err := testdb.Create(ctx, "pgkit_worker_test")
		if err != nil {
			shared.err = err
			return
		}
		shared.db, shared.err = sql.Open("pgx", connString)
		if shared.err == nil {
			pingCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
			shared.err = shared.db.PingContext(pingCtx)
			cancel()
		}
		if shared.err == nil {
			var q *Client
			q, shared.err = New(shared.db)
			if shared.err == nil {
				shared.err = q.EnsureSchema(ctx)
			}
		}
	})
	if shared.err != nil {
		t.Fatalf("shared postgres: %v", shared.err)
	}
	q, err := New(shared.db)
	if err != nil {
		t.Fatalf("new queue: %v", err)
	}
	return q
}

func uniqueQueueName(t *testing.T) string {
	return fmt.Sprintf("%s-%d", t.Name(), time.Now().UnixNano())
}
