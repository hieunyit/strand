package admin_test

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"strand/internal/admin"
)

type blockingDeltaHandler struct {
	*mockHandler
	started chan struct{}
}

func (h *blockingDeltaHandler) VerifyDelta(ctx context.Context) (string, error) {
	close(h.started)
	<-ctx.Done()
	return "", ctx.Err()
}

// Close waited for in-flight requests whose context only ended at their own timeout: a running verify
// delta (30 minutes) held pipeline shutdown for up to that long.
func TestCloseCancelsInFlightVerifyDelta(t *testing.T) {
	h := &blockingDeltaHandler{mockHandler: newMockHandler(), started: make(chan struct{})}
	sock := filepath.Join(t.TempDir(), "admin.sock")
	srv := admin.NewServer(sock, h, nil)
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	go func() { _, _ = admin.NewClient(sock).VerifyDelta(context.Background()) }()
	select {
	case <-h.started:
	case <-time.After(5 * time.Second):
		t.Fatal("verify delta never reached the handler")
	}
	done := make(chan struct{})
	go func() { _ = srv.Close(); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Close is still waiting for the in-flight verify delta")
	}
}
