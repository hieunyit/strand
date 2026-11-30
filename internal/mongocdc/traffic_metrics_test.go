package mongocdc

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"

	"strand/internal/metrics"
)

func counterValue(t *testing.T, c prometheus.Counter) float64 {
	t.Helper()
	var m dto.Metric
	if err := c.Write(&m); err != nil {
		t.Fatal(err)
	}
	return m.GetCounter().GetValue()
}

// The MongoDB exporter publishes the change events and bytes read from the stream and the documents and
// bytes read by the snapshot under the shared strand_source_* / strand_snapshot_read_* names, adding
// only what is new at each export.
func TestExporterPublishesSourceTraffic(t *testing.T) {
	o := NewObserver("mp")
	m := metrics.NewMetrics(prometheus.NewRegistry())
	e := NewMetricsExporter(o, m, metrics.NewHealthChecker(0))
	o.received(300)
	o.received(200)
	o.snapshotRead(40)
	e.Export()
	o.received(100)
	o.snapshotRead(60)
	e.Export()
	e.Export()
	for name, c := range map[string]struct {
		got  prometheus.Counter
		want float64
	}{
		"source events":  {m.SourceEventsTotal.WithLabelValues("mp"), 3},
		"source bytes":   {m.SourceReadBytesTotal.WithLabelValues("mp"), 600},
		"snapshot rows":  {m.SnapshotReadRowsTotal.WithLabelValues("mp"), 2},
		"snapshot bytes": {m.SnapshotReadBytesTotal.WithLabelValues("mp"), 100},
	} {
		if v := counterValue(t, c.got); v != c.want {
			t.Errorf("%s = %v, want %v", name, v, c.want)
		}
	}
}
