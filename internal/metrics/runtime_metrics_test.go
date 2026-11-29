package metrics_test

import (
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"

	"strand/internal/metrics"
)

// /metrics must expose Go runtime and process metrics: the docs tell operators to watch GC and memory
// from Prometheus, which is impossible with a registry holding only strand_* series.
func TestMetricsExposeGoRuntimeAndProcess(t *testing.T) {
	m := metrics.NewMetrics(nil)
	srv := metrics.NewServer("127.0.0.1:0", m, metrics.NewHealthChecker(0), nil)
	if err := srv.Start(); err != nil {
		t.Fatalf("start metrics server: %v", err)
	}
	defer srv.Close()
	resp, err := http.Get(fmt.Sprintf("http://%s/metrics", srv.Addr()))
	if err != nil {
		t.Fatalf("GET /metrics: %v", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	for _, name := range []string{"go_gc_duration_seconds", "go_memstats_heap_alloc_bytes", "go_goroutines", "process_resident_memory_bytes", "process_open_fds"} {
		if !strings.Contains(string(body), "\n"+name+" ") && !strings.Contains(string(body), "\n"+name+"{") {
			t.Errorf("/metrics has no %s", name)
		}
	}
}
