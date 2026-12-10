package pipeline

import (
	"context"
	"sync"
	"time"

	"strand/internal/admin"
)

// postSeedProgress: where postSeedVerify is, shown with the verification evidence (Web, strand top) so an
// operator sees what "bootstrapping" waits for without reading the pipeline log.
type postSeedProgress struct {
	mu sync.Mutex
	p  *admin.VerificationProgress
}

func (s *postSeedProgress) phase(name string, windowEnds time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.p = &admin.VerificationProgress{Phase: name, WindowEndsAt: windowEnds, Since: time.Now().UTC()}
}

func (s *postSeedProgress) table(name string, done, total int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.p != nil {
		s.p.Table, s.p.Done, s.p.Total = name, done, total
	}
}

func (s *postSeedProgress) clear() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.p = nil
}

func (s *postSeedProgress) snapshot() *admin.VerificationProgress {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.p == nil {
		return nil
	}
	c := *s.p
	return &c
}

type verifyProgressKey struct{}

// withVerifyProgress: verifyTablesKeys reports each table it starts to fn (post-seed only; verify delta
// does not report).
func withVerifyProgress(ctx context.Context, fn func(table string, done, total int)) context.Context {
	return context.WithValue(ctx, verifyProgressKey{}, fn)
}

func verifyProgress(ctx context.Context) func(table string, done, total int) {
	fn, _ := ctx.Value(verifyProgressKey{}).(func(string, int, int))
	if fn == nil {
		return func(string, int, int) {}
	}
	return fn
}
