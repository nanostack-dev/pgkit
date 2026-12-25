package adminui

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/nanostack-dev/pgkit/workflow"
)

type errorLogger struct {
	mu     sync.Mutex
	errors []map[string]any
}

func (l *errorLogger) Debug(context.Context, string, map[string]any) {}
func (l *errorLogger) Info(context.Context, string, map[string]any)  {}
func (l *errorLogger) Warn(context.Context, string, map[string]any)  {}
func (l *errorLogger) Error(_ context.Context, _ string, fields map[string]any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.errors = append(l.errors, fields)
}

func (l *errorLogger) take() []map[string]any {
	l.mu.Lock()
	defer l.mu.Unlock()
	taken := l.errors
	l.errors = nil
	return taken
}

func TestAServerErrorIsLoggedAndStaysOutOfTheResponse(t *testing.T) {
	queue := newOfflineQueue(t)
	logs := &errorLogger{}
	queue.SetLogger(logs)
	workflows, err := workflow.New(queue)
	if err != nil {
		t.Fatal(err)
	}
	server := newServer(t, queue, Options{Token: "secret", Workflow: workflows})

	for _, route := range []struct{ method, path, body string }{
		{http.MethodGet, "/api/dashboard/overview", ""},
		{http.MethodGet, "/api/dashboard/locks", ""},
		{http.MethodGet, "/api/dashboard/queue/queues", ""},
		{http.MethodGet, "/api/dashboard/queue/jobs", ""},
		{http.MethodGet, "/api/dashboard/queue/jobs/1", ""},
		{http.MethodGet, "/api/dashboard/workflow/workflows", ""},
		{http.MethodGet, "/api/dashboard/workflow/runs", ""},
		{http.MethodGet, "/api/dashboard/workflow/runs/r", ""},
		{http.MethodGet, "/api/dashboard/workflow/runs/r/tree", ""},
		{http.MethodPost, "/api/dashboard/queue/jobs", `{"queue_name":"q","payload":1}`},
		{http.MethodPost, "/api/dashboard/queue/jobs/1/replay", ""},
		{http.MethodDelete, "/api/dashboard/queue/jobs/1", ""},
		{http.MethodPost, "/api/dashboard/workflow/runs/r/cancel", ""},
	} {
		t.Run(route.method+" "+route.path, func(t *testing.T) {
			resp, body := rawRequest(t, route.method, server.URL+route.path, route.body,
				map[string]string{requestHeaderRequestedWith: requestHeaderRequestedWithUI})
			if resp.StatusCode != http.StatusInternalServerError || strings.TrimSpace(string(body)) != `{"error":"Internal Server Error"}` {
				t.Fatalf("response = %d %s, want a 500 with only the status text", resp.StatusCode, body)
			}
			logged := logs.take()
			if len(logged) != 1 {
				t.Fatalf("logged errors = %v, want one", logged)
			}
			cause, _ := logged[0]["error"].(string)
			if !strings.Contains(cause, "127.0.0.1") || logged[0]["method"] != route.method || logged[0]["path"] != route.path {
				t.Fatalf("logged %v, want the connection error with its method and path", logged[0])
			}
		})
	}
}

func TestARequestTheClientLeftIsNotLoggedAsAnError(t *testing.T) {
	queue := newOfflineQueue(t)
	logs := &errorLogger{}
	queue.SetLogger(logs)
	ui, err := New(queue, Options{Token: "secret"})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	req := httptest.NewRequestWithContext(ctx, http.MethodGet, "/api/dashboard/locks", nil)
	req.SetBasicAuth("admin", "secret")

	ui.Handler().ServeHTTP(httptest.NewRecorder(), req)

	if logged := logs.take(); len(logged) != 0 {
		t.Fatalf("logged errors = %v, want none", logged)
	}
}
