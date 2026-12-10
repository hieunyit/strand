package pipeline

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"sync"

	"strand/internal/admin"
)

// A `strand verify --mode full` of every table, run while post-seed verification is pending, compares
// every row of the source with the target. When it finds no difference, the sample pass and the post-seed
// window of postSeedVerify prove nothing more: only the rows changed after the full verify read them are
// left, and the pipeline has recorded every key CDC touched since it started (touchPostSeed). The full
// verify asks for a token when it starts; the token belongs to this run of the pipeline, whose key
// tracking has been on since before the verify began, so the changed-key pass that follows covers every
// change the verify could have missed. A restart issues a new token and the old verify no longer counts.
type externalFullVerify struct {
	mu    sync.Mutex
	token string
	once  sync.Once
	done  chan struct{}
}

func (e *externalFullVerify) arm() {
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	e.mu.Lock()
	e.token = hex.EncodeToString(b)
	e.mu.Unlock()
}

func (e *externalFullVerify) current() string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.token
}

// signalled: a clean full verify was accepted.
func (e *externalFullVerify) signalled() <-chan struct{} { return e.done }

var _ admin.FullVerifyListener = (*adminHandler)(nil)

func (h *adminHandler) VerifyFullBegin(ctx context.Context) (string, error) {
	if err := h.ready(); err != nil {
		return "", err
	}
	return h.p.verifyFullBegin()
}

func (h *adminHandler) VerifyFullDone(ctx context.Context, token string, tables []string) (string, error) {
	if err := h.ready(); err != nil {
		return "", err
	}
	return h.p.verifyFullDone(token, tables)
}

var errNoPostSeedPending = errors.New("no post-seed verification is pending in this pipeline")

func (p *Pipeline) verifyFullBegin() (string, error) {
	tok := p.fullVerify.current()
	if !p.verifying.Load() || tok == "" || !p.touched.active(touchPostSeed) {
		return "", errNoPostSeedPending
	}
	return tok, nil
}

func (p *Pipeline) verifyFullDone(token string, tables []string) (string, error) {
	tok := p.fullVerify.current()
	if !p.verifying.Load() || tok == "" || !p.touched.active(touchPostSeed) {
		return "", errNoPostSeedPending
	}
	if token == "" || token != tok {
		return "", errors.New("the pipeline restarted after this full verify began: the rows it changed meanwhile were not tracked; " +
			"post-seed verification continues on its own")
	}
	got := make(map[string]bool, len(tables))
	for _, t := range tables {
		got[t] = true
	}
	var missing []string
	for _, t := range p.verificationScope() {
		if !got[t.evidence.Table] {
			missing = append(missing, t.evidence.Table)
		}
	}
	if len(missing) > 0 {
		if len(missing) > 10 {
			missing = append(missing[:10], fmt.Sprintf("and %d more", len(missing)-10))
		}
		return "", fmt.Errorf("the full verify did not cover every table of the pipeline (missing %s): post-seed verification continues on its own",
			strings.Join(missing, ", "))
	}
	p.fullVerify.once.Do(func() {
		close(p.fullVerify.done)
		p.log.Info("post-seed verify: a full verify of every table found no difference; skipping the sample pass and the post-seed window, checking the keys changed since",
			"tables", len(tables))
	})
	return "post-seed verification now checks only the rows changed since the full verify began", nil
}
