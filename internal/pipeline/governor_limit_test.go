package pipeline

import (
	"context"
	"errors"
	"math"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"

	"strand/internal/metrics"
	"strand/internal/model"
)

// strand_governor_limit{kind="hard"} reports the hard limit the governor really uses: onoff doubles an
// unset hard limit, GRACE v2 doubles one below soft, static keeps the configured value (0 = none, the
// series is then not exported).
func TestGovernorHardLimitIsTheEffectiveOne(t *testing.T) {
	for _, c := range []struct {
		algo       string
		soft, hard int
		noSignals  bool
		want       float64
	}{
		{"onoff", 600, 0, false, 1200},
		{"onoff", 600, 800, false, 800},
		{"grace-v2", 600, 300, false, 1200},
		{"grace-v2", 600, 900, false, 900},
		{"static", 600, 0, false, 0},
		{"grace-v2", 600, 0, true, 0}, // no signal access: static
	} {
		p := wiringPipeline(model.EnginePG, c.algo)
		p.cfg.Resources.Source.IOPS.Soft, p.cfg.Resources.Source.IOPS.Hard = c.soft, c.hard
		var probeErr error
		if c.noSignals {
			probeErr = errors.New("permission denied for view pg_stat_replication (SQLSTATE 42501)")
		}
		p.src = fakePGSource(probeErr, "-1", 0, 0)
		if err := p.setupGovernor(context.Background()); err != nil {
			t.Fatal(err)
		}
		if p.govHardRate != c.want {
			t.Errorf("%s soft=%d hard=%d (algo %s): hard limit %v, want %v", c.algo, c.soft, c.hard, p.govAlgo, p.govHardRate, c.want)
		}
	}
}

// strand_retention_headroom_seconds is only meaningful during bootstrap: outside it the gauge is NaN, so
// the StrandRetentionRisk rule (`< 3600`) stays quiet, instead of keeping the last bootstrap value (which
// kept the alert firing) or 0 (which fires it too); a negative headroom during bootstrap is kept as is.
func TestRetentionHeadroomResetsAfterBootstrap(t *testing.T) {
	p := &Pipeline{id: "rh", metrics: metrics.NewMetrics(prometheus.NewRegistry())}
	read := func() float64 {
		var m dto.Metric
		if err := p.metrics.RetentionHeadroomSeconds.WithLabelValues("rh").Write(&m); err != nil {
			t.Fatal(err)
		}
		return m.GetGauge().GetValue()
	}
	p.setRetentionHeadroom("bootstrap", 1800, true)
	if v := read(); v != 1800 {
		t.Fatalf("bootstrap headroom %v", v)
	}
	p.setRetentionHeadroom("bootstrap", 0, false) // not measurable this tick: keep the last value
	if v := read(); v != 1800 {
		t.Fatalf("headroom after a failed read %v", v)
	}
	p.setRetentionHeadroom("bootstrap", -120, true) // binlog already purged: must stay visible to the alert
	if v := read(); v != -120 {
		t.Fatalf("negative headroom %v", v)
	}
	p.setRetentionHeadroom("synced", 0, false)
	if v := read(); !math.IsNaN(v) {
		t.Fatalf("headroom after bootstrap %v, want NaN", v)
	}
}
