package pipeline

import "context"

// Metrics returns the pipeline's Prometheus metrics (what observability.metrics serves over HTTP) over
// the admin socket, so the Web console reads them without a TCP port per pipeline.
func (h *adminHandler) Metrics(ctx context.Context) (string, error) {
	if err := h.ready(); err != nil {
		return "", err
	}
	m := h.p.metrics
	if m == nil || m.Registry == nil {
		return "", errNotReady
	}
	return m.Text()
}
