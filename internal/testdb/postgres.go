// Package testdb gives each test an empty PostgreSQL database. A test binary runs one
// disposable server, started on first use; Main stops it.
package testdb

import (
	"context"
	"database/sql"
	"fmt"
	"net/url"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
)

const cleanupTimeout = 20 * time.Second

var server struct {
	once      sync.Once
	container testcontainers.Container
	url       *url.URL
	admin     *sql.DB
	err       error
	databases atomic.Int64
}

// Main runs the tests of a package, then stops the server they shared. Call it from
// TestMain as os.Exit(testdb.Main(m)).
func Main(m *testing.M) int {
	code := m.Run()
	if server.admin != nil {
		_ = server.admin.Close()
	}
	if server.container != nil {
		ctx, cancel := context.WithTimeout(context.Background(), cleanupTimeout)
		defer cancel()
		_ = server.container.Terminate(ctx)
	}
	return code
}

// Open returns a pool on a new empty database, both removed when the test ends.
func Open(t *testing.T, ctx context.Context, prefix string) *sql.DB {
	t.Helper()
	db, err := sql.Open("pgx", DSN(t, ctx, prefix))
	if err != nil {
		t.Fatalf("open postgres: %v", err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("close postgres: %v", err)
		}
	})
	pingCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	if err := db.PingContext(pingCtx); err != nil {
		t.Fatalf("postgres ping: %v", err)
	}
	return db
}

// DSN returns the URL of a new empty database, dropped with its remaining connections
// when the test ends.
func DSN(t *testing.T, ctx context.Context, prefix string) string {
	t.Helper()
	dsn, drop, err := Create(ctx, prefix)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := drop(); err != nil {
			t.Errorf("drop database: %v", err)
		}
	})
	return dsn
}

// Create creates an empty database named after prefix and returns its URL and the
// function that drops it.
func Create(ctx context.Context, prefix string) (dsn string, drop func() error, err error) {
	server.once.Do(func() { server.err = start() })
	if server.err != nil {
		return "", nil, fmt.Errorf("start postgres: %w", server.err)
	}
	name := fmt.Sprintf("%s_%d", prefix, server.databases.Add(1))
	if _, err := server.admin.ExecContext(ctx, "CREATE DATABASE "+name); err != nil {
		return "", nil, fmt.Errorf("create database %s: %w", name, err)
	}
	database := *server.url
	database.Path = "/" + name
	drop = func() error {
		dropCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
		defer cancel()
		_, err := server.admin.ExecContext(dropCtx, "DROP DATABASE "+name+" WITH (FORCE)")
		return err
	}
	return database.String(), drop, nil
}

// start ignores the caller's context: the server outlives the test that needs it first.
func start() error {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	container, err := postgres.Run(ctx, "postgres:16-alpine",
		postgres.WithDatabase("postgres"),
		postgres.WithUsername("pgkit"),
		postgres.WithPassword("pgkit"),
		postgres.BasicWaitStrategies(),
		testcontainers.WithCmdArgs("-c", "fsync=off", "-c", "synchronous_commit=off"),
	)
	if container != nil {
		server.container = container
	}
	if err != nil {
		return err
	}
	dsn, err := container.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		return err
	}
	if server.url, err = url.Parse(dsn); err != nil {
		return err
	}
	server.admin, err = sql.Open("pgx", dsn)
	return err
}
