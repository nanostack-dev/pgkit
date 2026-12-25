package adminuifx

import (
	"context"
	"database/sql"
	"net"
	"net/http"
	"testing"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/nanostack-dev/pgkit/adminui"
	qpkg "github.com/nanostack-dev/pgkit/queue"
	"go.uber.org/fx"
)

func newApp(t *testing.T, addr string) *fx.App {
	t.Helper()
	db, err := sql.Open("pgx", "postgres://localhost:1/unused")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	queue, err := qpkg.New(db)
	if err != nil {
		t.Fatal(err)
	}
	app := fx.New(
		fx.NopLogger,
		fx.Supply(queue),
		Module(Options{StartServer: true, Addr: addr, UIOptions: adminui.Options{Token: "secret"}}),
	)
	if err := app.Err(); err != nil {
		t.Fatalf("build: %v", err)
	}
	return app
}

func TestAnAddressInUseStopsTheAppFromStarting(t *testing.T) {
	taken, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = taken.Close() })
	app := newApp(t, taken.Addr().String())

	if err := app.Start(context.Background()); err == nil {
		_ = app.Stop(context.Background())
		t.Fatal("Start() = nil, want the listen error")
	}
}

func TestTheServerAnswersOnceTheAppHasStarted(t *testing.T) {
	free, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := free.Addr().String()
	_ = free.Close()
	app := newApp(t, addr)
	if err := app.Start(context.Background()); err != nil {
		t.Fatalf("start: %v", err)
	}

	resp, err := http.Get("http://" + addr + "/")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401 without the token", resp.StatusCode)
	}

	if err := app.Stop(context.Background()); err != nil {
		t.Fatalf("stop: %v", err)
	}
	if _, err := http.Get("http://" + addr + "/"); err == nil {
		t.Fatal("the server still answers after Stop")
	}
}
