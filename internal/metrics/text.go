package metrics

import (
	"bytes"

	"github.com/prometheus/common/expfmt"
)

// Text returns every metric of the registry in the Prometheus text format: what /metrics serves, for the
// admin socket's metrics command.
func (m *Metrics) Text() (string, error) {
	fams, err := m.Registry.Gather()
	if err != nil && len(fams) == 0 {
		return "", err
	}
	var buf bytes.Buffer
	for _, f := range fams {
		if _, err := expfmt.MetricFamilyToText(&buf, f); err != nil {
			return "", err
		}
	}
	return buf.String(), nil
}
