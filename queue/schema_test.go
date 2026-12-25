package queue

import (
	"context"
	"sync"
	"testing"
)

func TestConcurrentEnsureSchemaOnAnEmptyDatabase(t *testing.T) {
	ctx := context.Background()
	for range 5 {
		q, err := New(createTestDB(t, ctx))
		if err != nil {
			t.Fatalf("new queue: %v", err)
		}
		start := make(chan struct{})
		var replicas sync.WaitGroup
		for range 8 {
			replicas.Go(func() {
				<-start
				if err := q.EnsureSchema(ctx); err != nil {
					t.Errorf("ensure schema: %v", err)
				}
			})
		}
		close(start)
		replicas.Wait()
	}
}
