package adminui

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestShutdownBeforeListenAndServeKeepsTheServerStopped(t *testing.T) {
	ui, err := New(newOfflineQueue(t), Options{Token: "secret"})
	if err != nil {
		t.Fatal(err)
	}
	if err := ui.Shutdown(context.Background()); err != nil {
		t.Fatalf("shutdown: %v", err)
	}
	served := make(chan error, 1)
	go func() { served <- ui.ListenAndServe("127.0.0.1:0") }()
	select {
	case err := <-served:
		if err != nil {
			t.Fatalf("listen after shutdown = %v, want nil", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the server started after Shutdown and keeps running")
	}
}

func TestShutdownWhileTheServerStartsStopsIt(t *testing.T) {
	ui, err := New(newOfflineQueue(t), Options{Token: "secret"})
	if err != nil {
		t.Fatal(err)
	}
	served := make(chan error, 1)
	go func() { served <- ui.ListenAndServe("127.0.0.1:0") }()
	if err := ui.Shutdown(context.Background()); err != nil {
		t.Fatalf("shutdown: %v", err)
	}
	select {
	case err := <-served:
		if err != nil {
			t.Fatalf("serve = %v, want nil", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the server survived Shutdown")
	}
}

func TestJobListPreviewsAreShortAndValid(t *testing.T) {
	ctx := context.Background()
	queue, _ := newClients(t, ctx, createTestDB(t, ctx))
	server := newServer(t, queue, Options{Token: "secret"})

	tests := []struct {
		name, queue string
		payload     []byte
		want        string
	}{
		{"large binary", "preview.binary", make([]byte, 1<<20), "base64:" + strings.Repeat("A", 160) + "..."},
		{"invalid utf-8 without control bytes", "preview.invalid", []byte{0xff, 0xfe}, "base64://4="},
		{"cut inside a character", "preview.unicode", []byte("a" + strings.Repeat("é", 100)), "a" + strings.Repeat("é", 59) + "..."},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			enqueueJob(t, ctx, queue, test.queue, test.payload, nil)
			var jobs listResponse[queueJob]
			getJSON(t, server.URL+"/api/dashboard/queue/jobs?queue="+test.queue, http.StatusOK, &jobs)
			if len(jobs.Items) != 1 {
				t.Fatalf("jobs = %d, want 1", len(jobs.Items))
			}
			if got := jobs.Items[0].PayloadPreview; got != test.want {
				t.Fatalf("preview has %d bytes and starts with %.140q, want %.140q", len(got), got, test.want)
			}
		})
	}
}
