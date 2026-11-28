package web

import (
	"regexp"
	"strings"
	"testing"
)

var maxLagKPI = regexp.MustCompile(`data-bind="max_lag">([^<]*)</div><div class="kpi-sub mono" data-bind="max_lag_pipeline">([^<]*)<`)

func overviewMaxLag(t *testing.T, e *testEnv) (value, sub string) {
	t.Helper()
	c, _ := e.loginOK()
	_, body := e.do(c, "GET", "/", "", nil)
	m := maxLagKPI.FindStringSubmatch(body)
	if m == nil {
		t.Fatalf("overview has no Max lag tile")
	}
	return m[1], m[2]
}

// Review DBA: ô Max lag hiện "0.00 s / no lag" cả khi chưa có pipeline, khi chưa có mẫu đo và khi mọi pipeline
// đo được 0 s. Chỉ hiện con số khi có số đo.
func TestOverviewMaxLagTellsNoDataFromZero(t *testing.T) {
	t.Run("no pipelines", func(t *testing.T) {
		e := newEnv(t, func(_ *testEnv, c *Config) { c.Pipelines = nil })
		if v, sub := overviewMaxLag(t, e); v != "-" || sub != "no pipelines" {
			t.Fatalf("Max lag with no pipeline: %q / %q", v, sub)
		}
		// Bản cập nhật trực tiếp (SSE) ghi đè ô này: cùng nội dung.
		if lo := e.srv.liveOverview(e.clock.Now()); lo.F["max_lag"] != "-" || lo.F["max_lag_pipeline"] != "no pipelines" {
			t.Fatalf("live Max lag with no pipeline: %q / %q", lo.F["max_lag"], lo.F["max_lag_pipeline"])
		}
	})
	t.Run("not sampled yet", func(t *testing.T) {
		e := newEnv(t, nil)
		if v, sub := overviewMaxLag(t, e); v != "-" || sub != "no lag data yet" {
			t.Fatalf("Max lag before any sample: %q / %q", v, sub)
		}
	})
	t.Run("measured zero", func(t *testing.T) {
		e := newEnv(t, nil)
		setTestLag(0)
		defer setTestLag(0.25)
		e.sampleNow()
		if v, sub := overviewMaxLag(t, e); v != "0.00 s" || sub != "every pipeline at 0 s" {
			t.Fatalf("Max lag measured at 0: %q / %q", v, sub)
		}
		if lo := e.srv.liveOverview(e.clock.Now()); lo.F["max_lag"] != "0.00 s" || lo.F["max_lag_pipeline"] != "every pipeline at 0 s" {
			t.Fatalf("live Max lag measured at 0: %q / %q", lo.F["max_lag"], lo.F["max_lag_pipeline"])
		}
	})
	t.Run("measured", func(t *testing.T) {
		e := newEnv(t, nil)
		e.sampleNow()
		if v, sub := overviewMaxLag(t, e); v != "0.25 s" || !strings.HasPrefix(sub, "orders") {
			t.Fatalf("Max lag measured: %q / %q", v, sub)
		}
	})
}
