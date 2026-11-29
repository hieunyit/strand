package pipeline

import (
	"context"
	"errors"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"

	"strand/internal/exitcode"
	"strand/internal/metrics"
	"strand/internal/model"
)

// strand_verify_incomplete_total was registered but never incremented: a delta verify that could not cover
// every changed key returned verify_incomplete while the metric stayed 0.
func TestVerifyIncompleteMetricCounts(t *testing.T) {
	id := model.TableID{Schema: "db", Table: "t"}
	m := metrics.NewMetrics(prometheus.NewRegistry())
	p := &Pipeline{id: "p1", touched: newTouchedKeys(1), metrics: m, srcEngine: model.EngineMySQL, dstEngine: model.EngineMySQL}
	p.touched.enable(touchDelta, true)
	p.touched.add(id, []model.Value{int64(1)})
	p.touched.add(id, []model.Value{int64(2)}) // over the tracking limit: the delta verify is incomplete
	_, err := p.VerifyDelta(context.Background())
	var xe *exitcode.Error
	if !errors.As(err, &xe) || xe.Code != exitcode.ErrVerifyIncomplete {
		t.Fatalf("VerifyDelta: %v, want verify_incomplete", err)
	}
	var got dto.Metric
	if err := m.VerifyIncompleteTotal.WithLabelValues("p1").Write(&got); err != nil {
		t.Fatal(err)
	}
	if got.GetCounter().GetValue() != 1 {
		t.Fatalf("strand_verify_incomplete_total = %v, want 1", got.GetCounter().GetValue())
	}
}
