package pipeline

import (
	"context"
	"errors"
	"fmt"
	"time"

	"strand/internal/admin"
)

// startupStep is what the process is doing before it runs (admin `top` while state is "starting").
type startupStep struct {
	name        string
	at          time.Time
	done, total int // progress of a step that goes table by table (0 = none)
}

func (p *Pipeline) setStep(name string) {
	p.step.Store(&startupStep{name: name, at: time.Now()})
}

// stepProgress records how far the current step is (done of total), keeping its start time.
func (p *Pipeline) stepProgress(done, total int) {
	if s := p.step.Load(); s != nil {
		p.step.Store(&startupStep{name: s.name, at: s.at, done: done, total: total})
	}
}

// startupStep returns the current step and how long it has taken ("" once running).
func (p *Pipeline) startupStep() (string, float64) {
	s := p.step.Load()
	if s == nil || p.running.Load() {
		return "", 0
	}
	name := s.name
	if s.total > 0 {
		name = fmt.Sprintf("%s (%d/%d tables)", s.name, s.done, s.total)
	}
	return name, time.Since(s.at).Seconds()
}

type tableProgressKey struct{}

// withTableProgress lets a table-by-table load report its progress.
func withTableProgress(ctx context.Context, f func(done, total int)) context.Context {
	return context.WithValue(ctx, tableProgressKey{}, f)
}

func reportTableProgress(ctx context.Context, done, total int) {
	if f, ok := ctx.Value(tableProgressKey{}).(func(done, total int)); ok {
		f(done, total)
	}
}

// startAdminSocket opens the admin socket. The process opens it first thing, so `top` answers
// ("starting", with the step) while it connects and loads the schema, which can take minutes. A
// path held by a live process (another instance of the pipeline) is left alone here: the pipeline
// lock decides (exit 4), and the socket is opened again once the lock is held.
func (p *Pipeline) startAdminSocket(early bool) (*admin.Server, error) {
	sock := p.cfg.Observability.AdminSocket
	if sock == "" {
		return nil, nil
	}
	as := admin.NewServer(sock, &adminHandler{p: p}, p.log)
	if err := as.Start(); err != nil {
		if early && errors.Is(err, admin.ErrSocketInUse) {
			return nil, nil
		}
		return nil, fmt.Errorf("start admin socket: %w", err)
	}
	return as, nil
}
