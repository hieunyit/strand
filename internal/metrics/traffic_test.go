package metrics

import (
	"database/sql"
	"os"
	"path/filepath"
	"testing"

	_ "github.com/go-sql-driver/mysql"
	dto "github.com/prometheus/client_model/go"
)

// gather returns the value of every series of name, keyed by its labels ("k=v,k=v").
func gather(t *testing.T, m *Metrics, name string) map[string]float64 {
	t.Helper()
	fams, err := m.Registry.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	out := map[string]float64{}
	for _, f := range fams {
		if f.GetName() != name {
			continue
		}
		for _, s := range f.GetMetric() {
			key := ""
			for _, l := range s.GetLabel() {
				if key != "" {
					key += ","
				}
				key += l.GetName() + "=" + l.GetValue()
			}
			out[key] = value(s)
		}
	}
	return out
}

func value(s *dto.Metric) float64 {
	switch {
	case s.Counter != nil:
		return s.Counter.GetValue()
	case s.Gauge != nil:
		return s.Gauge.GetValue()
	case s.Histogram != nil:
		return float64(s.Histogram.GetSampleCount())
	}
	return 0
}

// The traffic, latency and limit metrics are registered with a pipeline label, and SourceTraffic counts
// events and bytes.
func TestTrafficMetricsRegistered(t *testing.T) {
	m := NewMetrics(nil)
	recv := m.SourceTraffic("p1")
	recv(1, 120)
	recv(1, 80)
	recv(0, 30) // PostgreSQL keepalive: bytes only
	if got := gather(t, m, "strand_source_events_total")["pipeline=p1"]; got != 2 {
		t.Errorf("source events = %v, want 2", got)
	}
	if got := gather(t, m, "strand_source_read_bytes_total")["pipeline=p1"]; got != 230 {
		t.Errorf("source bytes = %v, want 230", got)
	}
	m.ApplyBatchDuration.WithLabelValues("p1").Observe(0.02)
	m.TargetCommitDuration.WithLabelValues("p1").Observe(0.003)
	m.CheckpointWriteDuration.WithLabelValues("p1").Observe(0.001)
	m.ApplyBatchRows.WithLabelValues("p1").Observe(40)
	m.SnapshotReadRowsTotal.WithLabelValues("p1").Add(5)
	m.SnapshotReadBytesTotal.WithLabelValues("p1").Add(500)
	m.TargetStatementsTotal.WithLabelValues("p1").Add(3)
	m.TargetWriteBytesTotal.WithLabelValues("p1").Add(300)
	m.GovernorLimit.WithLabelValues("p1", "soft").Set(600)
	for _, name := range []string{
		"strand_apply_batch_duration_seconds", "strand_target_commit_duration_seconds",
		"strand_checkpoint_write_duration_seconds", "strand_apply_batch_rows",
		"strand_snapshot_read_rows_total", "strand_snapshot_read_bytes_total",
		"strand_target_statements_total", "strand_target_write_bytes_total",
	} {
		if got := gather(t, m, name)["pipeline=p1"]; got == 0 {
			t.Errorf("%s not exported for pipeline p1", name)
		}
	}
	if got := gather(t, m, "strand_governor_limit")["kind=soft,pipeline=p1"]; got != 600 {
		t.Errorf("governor soft limit = %v", got)
	}
}

// Pool statistics of each database handle come out as go_sql_* with db_name and pipeline labels.
func TestRegisterDBStats(t *testing.T) {
	m := NewMetrics(nil)
	src, err := sql.Open("mysql", "u:p@tcp(127.0.0.1:1)/x")
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	src.SetMaxOpenConns(7)
	dst, _ := sql.Open("mysql", "u:p@tcp(127.0.0.1:1)/y")
	defer dst.Close()
	m.RegisterDBStats("p1", "source", src)
	m.RegisterDBStats("p1", "target", dst)
	m.RegisterDBStats("p1", "source", src) // twice: ignored, no panic
	m.RegisterDBStats("p1", "nil", nil)
	got := gather(t, m, "go_sql_max_open_connections")
	if got["db_name=source,pipeline=p1"] != 7 {
		t.Errorf("source pool: %v", got)
	}
	if _, ok := got["db_name=target,pipeline=p1"]; !ok || len(got) != 2 {
		t.Errorf("pools: %v", got)
	}
	for _, name := range []string{"go_sql_open_connections", "go_sql_in_use_connections", "go_sql_wait_count_total", "go_sql_wait_duration_seconds_total"} {
		if len(gather(t, m, name)) != 2 {
			t.Errorf("%s missing", name)
		}
	}
}

// process_io_*_bytes_total come from /proc/self/io (read_bytes/write_bytes), and nothing is exported
// where the file is missing.
func TestProcessIOCollector(t *testing.T) {
	dir := t.TempDir()
	f := filepath.Join(dir, "io")
	if err := os.WriteFile(f, []byte("rchar: 900\nwchar: 800\nsyscr: 5\nsyscw: 6\nread_bytes: 4096\nwrite_bytes: 8192\ncancelled_write_bytes: 0\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	old := procIOPath
	defer func() { procIOPath = old }()
	procIOPath = f
	m := NewMetrics(nil)
	if got := gather(t, m, "process_io_read_bytes_total")[""]; got != 4096 {
		t.Errorf("read bytes = %v", got)
	}
	if got := gather(t, m, "process_io_write_bytes_total")[""]; got != 8192 {
		t.Errorf("write bytes = %v", got)
	}
	procIOPath = filepath.Join(dir, "missing")
	if got := gather(t, m, "process_io_read_bytes_total"); len(got) != 0 {
		t.Errorf("exported without /proc/self/io: %v", got)
	}
}
