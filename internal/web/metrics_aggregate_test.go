package web

import (
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/prometheus/common/expfmt"

	"strand/internal/admin"
)

// The console's /metrics carried only the backup metrics; a pipeline's metrics were on its own port, usually
// loopback only, with no link anywhere. GET /metrics is now the one endpoint: backup metrics plus every
// pipeline's metrics, each series labelled with its pipeline, and which pipelines could not be read.
func TestConsoleMetricsAggregatesPipelines(t *testing.T) {
	ms := newMetricsServer(t, func() string {
		return "# HELP strand_lag_seconds Replication lag.\n# TYPE strand_lag_seconds gauge\nstrand_lag_seconds{pipeline=\"orders\"} 1.5\n" +
			"# HELP strand_apply_rows_total Rows applied.\n# TYPE strand_apply_rows_total counter\nstrand_apply_rows_total{pipeline=\"orders\"} 1234\n" +
			"# HELP go_goroutines Number of goroutines.\n# TYPE go_goroutines gauge\ngo_goroutines 42\n" +
			"# HELP strand_backup_last_size_bytes not the pipeline's to report\n# TYPE strand_backup_last_size_bytes gauge\nstrand_backup_last_size_bytes 1\n"
	})
	// A second pipeline whose /metrics does not answer (stopped).
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	dead := l.Addr().String()
	l.Close()
	e := newEnv(t, func(e *testEnv, c *Config) {
		billing := filepath.Join(e.dir, "billing.yaml")
		yml := strings.Replace(fmt.Sprintf(pipelineYAML, filepath.Join(e.dir, "spool"), e.sock), "name: orders", "name: billing", 1)
		if err := os.WriteFile(billing, []byte(yml+"  metrics: \""+dead+"\"\n"), 0o640); err != nil {
			t.Fatal(err)
		}
		c.Pipelines = append(c.Pipelines, PipelineEntry{Name: "billing", Config: billing})
	})
	cfgPath := e.srv.reg.Get("orders").ConfigPath
	raw, err := os.ReadFile(cfgPath)
	if err != nil {
		t.Fatal(err)
	}
	e.writePipelineFile("orders", cfgPath, string(raw)+"  metrics: \""+ms+"\"\n", 0o640)

	if resp, _ := e.do(e.client(), "GET", "/metrics", "", nil); resp.StatusCode != 401 {
		t.Fatalf("anonymous /metrics: %d", resp.StatusCode)
	}
	c, _ := e.loginOK()
	resp, body := e.do(c, "GET", "/metrics", "", nil)
	if resp.StatusCode != 200 {
		t.Fatalf("/metrics: %d\n%s", resp.StatusCode, body)
	}
	for _, want := range []string{
		`strand_lag_seconds{pipeline="orders"} 1.5`,
		`strand_apply_rows_total{pipeline="orders"} 1234`,
		"# TYPE strand_apply_rows_total counter",
		`go_goroutines{pipeline="orders"} 42`, // runtime series get the pipeline's name
		`strand_web_pipeline_metrics_up{pipeline="orders"} 1`,
		`strand_web_pipeline_metrics_up{pipeline="billing"} 0`,
		"strand_web_backup_metrics_up 1",
		"# TYPE strand_backup_recent_check_failures gauge",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/metrics lacks %q", want)
		}
	}
	if strings.Contains(body, "not the pipeline's to report") {
		t.Error("a pipeline overrode a console metric family")
	}
	// Prometheus can parse it: every family once.
	var p expfmt.TextParser
	if _, err := p.TextToMetricFamilies(strings.NewReader(body)); err != nil {
		t.Fatalf("/metrics is not valid Prometheus text: %v\n%s", err, body)
	}
}

// metricsPipeline answers the admin metrics command like a pipeline of this version.
type metricsPipeline struct {
	*recPipeline
	text string
	id   string // PipelineID reported by top
}

func (m metricsPipeline) Metrics(context.Context) (string, error) { return m.text, nil }

func (m metricsPipeline) Top(ctx context.Context) (*admin.TopInfo, error) {
	t, err := m.recPipeline.Top(ctx)
	if t != nil && m.id != "" {
		t.PipelineID = m.id
	}
	return t, err
}

// A pipeline created by the wizard no longer has a /metrics port (observability.metrics): the console
// reads its metrics over the admin socket, labels them with the pipeline and counts it as up.
func TestConsoleMetricsOverAdminSocket(t *testing.T) {
	e := newEnv(t, func(e *testEnv, c *Config) {
		sock := filepath.Join(filepath.Dir(e.sock), "b.sock")
		asrv := admin.NewServer(sock, metricsPipeline{recPipeline: &recPipeline{mockPipeline: &mockPipeline{}}, id: "billing",
			text: "# HELP strand_lag_seconds Replication lag.\n# TYPE strand_lag_seconds gauge\nstrand_lag_seconds{phase=\"synced\"} 7\n"}, nil)
		if err := asrv.Start(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = asrv.Close() })
		billing := filepath.Join(e.dir, "billing.yaml")
		yml := strings.Replace(fmt.Sprintf(pipelineYAML, filepath.Join(e.dir, "spool"), sock), "name: orders", "name: billing", 1)
		if strings.Contains(yml, "metrics:") {
			t.Fatal("test config has a metrics port")
		}
		if err := os.WriteFile(billing, []byte(yml), 0o640); err != nil {
			t.Fatal(err)
		}
		c.Pipelines = append(c.Pipelines, PipelineEntry{Name: "billing", Config: billing})
	})
	c, _ := e.loginOK()
	resp, body := e.do(c, "GET", "/metrics", "", nil)
	if resp.StatusCode != 200 {
		t.Fatalf("/metrics: %d\n%s", resp.StatusCode, body)
	}
	for _, want := range []string{`strand_lag_seconds{phase="synced",pipeline="billing"} 7`, `strand_web_pipeline_metrics_up{pipeline="billing"} 1`} {
		if !strings.Contains(body, want) {
			t.Errorf("/metrics lacks %q\n%s", want, body)
		}
	}
	// The sampler reads them the same way (overview totals).
	e.sampleNow()
	if sn := e.srv.Sampler().Latest("billing"); sn == nil || len(sn.Metrics) == 0 {
		t.Errorf("sampler did not read the metrics over the socket: %+v", sn)
	}
}

// Review: two pipelines whose configs name the same admin socket (a copied YAML) read the same process,
// so the second one's /metrics carried the first one's series under its own name. The console now checks
// the pipeline the socket answers for and reports the other one as not read.
func TestConsoleMetricsSharedSocketNotAttributed(t *testing.T) {
	e := newEnv(t, func(e *testEnv, c *Config) {
		sock := filepath.Join(filepath.Dir(e.sock), "s.sock")
		asrv := admin.NewServer(sock, metricsPipeline{recPipeline: &recPipeline{mockPipeline: &mockPipeline{}}, id: "orders",
			text: "# HELP strand_lag_seconds Replication lag.\n# TYPE strand_lag_seconds gauge\nstrand_lag_seconds{phase=\"synced\"} 9\n"}, nil)
		if err := asrv.Start(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = asrv.Close() })
		copied := filepath.Join(e.dir, "copied.yaml")
		yml := strings.Replace(fmt.Sprintf(pipelineYAML, filepath.Join(e.dir, "spool"), sock), "name: orders", "name: copied", 1)
		if err := os.WriteFile(copied, []byte(yml), 0o640); err != nil {
			t.Fatal(err)
		}
		c.Pipelines = append(c.Pipelines, PipelineEntry{Name: "copied", Config: copied})
	})
	c, _ := e.loginOK()
	_, body := e.do(c, "GET", "/metrics", "", nil)
	if strings.Contains(body, `pipeline="copied"} 9`) || !strings.Contains(body, `strand_web_pipeline_metrics_up{pipeline="copied"} 0`) {
		t.Errorf("metrics of another pipeline attributed to copied:\n%s", body)
	}
	e.sampleNow()
	if sn := e.srv.Sampler().Latest("copied"); sn == nil || len(sn.Metrics) != 0 {
		t.Errorf("sampler took another pipeline's metrics: %+v", sn)
	}
}
