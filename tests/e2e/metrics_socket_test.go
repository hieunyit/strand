package e2e

import (
	"context"
	"strings"
	"testing"
	"time"

	"strand/internal/admin"
)

// A running pipeline returns its Prometheus metrics over the admin socket (the Web console reads them
// there instead of from a /metrics port per pipeline).
func TestG1_E2E_MetricsOverAdminSocket(t *testing.T) {
	src, dst := newPair(t)
	cfg := strandCfg{Name: "e2e-metrics-socket", SourceDSN: src.RootDSN, TargetDSN: dst.RootDSN + "strand",
		Include: []string{"app.*"}, Exclude: []string{"app.ignored"}, Dir: testDir(t)}
	p := startStrand(t, cfg.write(t))
	defer func() {
		if !p.exited() {
			p.kill9()
		}
	}()
	waitSynced(t, &cfg, p, 3*time.Minute)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	text, err := admin.NewClient(cfg.Socket).Metrics(ctx)
	if err != nil {
		t.Fatalf("metrics over the admin socket: %v", err)
	}
	for _, want := range []string{"# TYPE strand_source_events_total counter", `strand_source_events_total{pipeline="e2e-metrics-socket"}`, "go_goroutines "} {
		if !strings.Contains(text, want) {
			t.Errorf("metrics lack %q\n%s", want, text)
		}
	}
}
