package workflow

import (
	"sync"
	"testing"
)

func TestConcurrentEnsureSchemaOnAnEmptyDatabase(t *testing.T) {
	h := newHarness(t)
	for range 5 {
		h.exec(`DROP TABLE pgworkflow_meta, pgworkflow_signals, pgworkflow_steps, pgworkflow_runs`)
		start := make(chan struct{})
		var replicas sync.WaitGroup
		for range 8 {
			replicas.Go(func() {
				<-start
				if err := h.client.EnsureSchema(h.ctx); err != nil {
					t.Errorf("ensure schema: %v", err)
				}
			})
		}
		close(start)
		replicas.Wait()
	}
}
