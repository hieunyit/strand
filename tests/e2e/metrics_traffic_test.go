package e2e

import (
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"
)

// scrapeSeries reads /metrics into series → value ("name{labels}" as exposed, without spaces).
func scrapeSeries(t *testing.T, addr string) map[string]float64 {
	t.Helper()
	resp, err := http.Get("http://" + addr + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	out := map[string]float64{}
	for _, line := range strings.Split(string(body), "\n") {
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		i := strings.LastIndexByte(line, ' ')
		if i < 0 {
			continue
		}
		if v, err := strconv.ParseFloat(line[i+1:], 64); err == nil {
			out[line[:i]] = v
		}
	}
	return out
}

// series returns the value of the series of name whose labels contain every wanted pair.
func series(m map[string]float64, name string, labels ...string) (float64, bool) {
	for k, v := range m {
		if !strings.HasPrefix(k, name+"{") && k != name {
			continue
		}
		ok := true
		for _, l := range labels {
			if !strings.Contains(k, l) {
				ok = false
				break
			}
		}
		if ok {
			return v, true
		}
	}
	return 0, false
}

// checkTrafficMetrics: the traffic, pool, latency, limit and disk metrics of pipeline are exported with
// values that moved (not only registered).
func checkTrafficMetrics(t *testing.T, m map[string]float64, pipeline string, snapshot bool, soft, hard float64) {
	t.Helper()
	pl := fmt.Sprintf(`pipeline=%q`, pipeline)
	positive := []string{
		"strand_source_events_total", "strand_source_read_bytes_total",
		"strand_target_statements_total", "strand_target_write_bytes_total",
		"strand_apply_batch_duration_seconds_count", "strand_apply_batch_rows_count",
		"strand_target_commit_duration_seconds_count", "strand_checkpoint_write_duration_seconds_count",
	}
	if snapshot {
		positive = append(positive, "strand_snapshot_read_rows_total", "strand_snapshot_read_bytes_total")
	}
	for _, name := range positive {
		if v, ok := series(m, name, pl); !ok || v <= 0 {
			t.Errorf("%s{%s} = %v (exported %v), want > 0", name, pl, v, ok)
		}
	}
	if v, _ := series(m, "strand_source_read_bytes_total", pl); v > 0 {
		if ev, _ := series(m, "strand_source_events_total", pl); v < ev {
			t.Errorf("source bytes %v < source events %v", v, ev)
		}
	}
	if v, ok := series(m, "strand_governor_limit", pl, `kind="soft"`); !ok || v != soft {
		t.Errorf("soft limit %v (%v), want %v", v, ok, soft)
	}
	if v, ok := series(m, "strand_governor_limit", pl, `kind="hard"`); !ok || v != hard {
		t.Errorf("hard limit %v (%v), want %v", v, ok, hard)
	}
	for _, db := range []string{"source", "target"} {
		if v, ok := series(m, "go_sql_max_open_connections", pl, fmt.Sprintf(`db_name=%q`, db)); !ok {
			t.Errorf("no pool metrics for %s (%v)", db, v)
		}
		if _, ok := series(m, "go_sql_wait_count_total", pl, fmt.Sprintf(`db_name=%q`, db)); !ok {
			t.Errorf("no go_sql_wait_count_total for %s", db)
		}
	}
	for _, name := range []string{"process_io_read_bytes_total", "process_io_write_bytes_total"} {
		if _, ok := series(m, name); !ok {
			t.Errorf("%s not exported", name)
		}
	}
}

// MySQL → MySQL with an initial copy and live writes: every new metric moves.
func TestE2E_MetricsTrafficMySQL(t *testing.T) {
	src, dst := newPair(t)
	wl := newWorkload(src.DB, 1)
	wl.Preload(t, 2000)
	wl.Start(2, 2000)
	defer wl.Stop()
	cfg := strandCfg{Name: "e2e-traffic", SourceDSN: src.RootDSN, TargetDSN: dst.RootDSN + "strand",
		Include: []string{"app.*"}, Exclude: []string{"app.ignored"}, Dir: testDir(t), MetricsAddr: freeAddr(t), SourceIOPS: 4000}
	p := startStrand(t, cfg.write(t))
	waitSynced(t, &cfg, p, 3*time.Minute)
	time.Sleep(3 * time.Second)
	m := scrapeSeries(t, cfg.MetricsAddr)
	checkTrafficMetrics(t, m, "e2e-traffic", true, 4000, 6000)
	if rows, _ := series(m, "strand_snapshot_read_rows_total", `pipeline="e2e-traffic"`); rows < 2000 {
		t.Errorf("snapshot read %v rows, preloaded 2000", rows)
	}
	// Counters only grow while the workload runs.
	before, _ := series(m, "strand_source_events_total", `pipeline="e2e-traffic"`)
	time.Sleep(3 * time.Second)
	after, _ := series(scrapeSeries(t, cfg.MetricsAddr), "strand_source_events_total", `pipeline="e2e-traffic"`)
	if after <= before {
		t.Errorf("source events did not grow under load: %v → %v", before, after)
	}
	p.stop(t)
}

// PostgreSQL → PostgreSQL from a slot position (no initial copy).
func TestE2E_MetricsTrafficPG(t *testing.T) {
	slot, pub := "strand_e2e_traffic", "strand_e2e_traffic_pub"
	src, dst, lsn := setupPGPair(t, slot, pub)
	cfg := strandCfg{Name: "e2e-pg-traffic", SourceKind: "postgres", TargetKind: "postgres",
		SourceDSN: src.DSN, TargetDSN: dst.DSN, SourceExtra: fmt.Sprintf(", slot: %s, publication: %s", slot, pub),
		Include: []string{"app.items", "app.accounts", "app.marker"}, Dir: testDir(t), Bootstrap: "start_at",
		SourceIOPS: 2000, MetricsAddr: freeAddr(t)}
	p := startStrand(t, cfg.write(t), "--start-at", lsn)
	waitSynced(t, &cfg, p, time.Minute)
	wl := newPGWorkload(src.DB, 7)
	wl.Start(2, 3000)
	time.Sleep(6 * time.Second)
	wl.Stop()
	time.Sleep(2 * time.Second)
	checkTrafficMetrics(t, scrapeSeries(t, cfg.MetricsAddr), "e2e-pg-traffic", false, 2000, 3000)
	p.stop(t)
}
