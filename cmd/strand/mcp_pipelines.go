package main

import (
	"context"
	"errors"
	"sort"
	"strings"
	"sync"
	"time"

	"strand/internal/admin"
	"strand/internal/config"
	"strand/internal/mcp"
	"strand/internal/mcpsvc"
	"strand/internal/web"
	"strand/internal/web/store"
)

// pipelineMCPService answers the MCP pipeline tools: the pipelines registered in the Web metadata database
// (read only), and their live state from each pipeline's admin socket (top, status, tables, checkpoint,
// events), the same commands the Web console samples. It never pauses, resumes or changes a pipeline. A
// pipeline whose socket cannot be reached is reported as not running, with the reason.
type pipelineMCPService struct {
	st      store.Store
	dial    func(socket string) pipelineAdmin
	timeout time.Duration
}

// pipelineAdmin is the read-only part of the admin socket client.
type pipelineAdmin interface {
	Top(ctx context.Context) (*admin.TopInfo, error)
	Status(ctx context.Context) (*admin.StatusInfo, error)
	Tables(ctx context.Context) ([]admin.TableInfo, error)
	CheckpointShow(ctx context.Context) (*admin.CheckpointResult, error)
	Events(ctx context.Context) ([]admin.EventRecord, error)
}

func newPipelineMCPService(st store.Store) pipelineMCPService {
	return pipelineMCPService{st: st, timeout: 3 * time.Second,
		dial: func(socket string) pipelineAdmin { return admin.NewClient(socket) }}
}

type mcpPipeline struct {
	row    store.Pipeline
	cfg    *config.Config
	cfgErr string
}

func (s pipelineMCPService) pipelines(ctx context.Context) ([]mcpPipeline, error) {
	rows, err := s.st.ListPipelines(ctx)
	if err != nil {
		return nil, err
	}
	sort.Slice(rows, func(i, j int) bool { return rows[i].Name < rows[j].Name })
	out := make([]mcpPipeline, 0, len(rows))
	for _, row := range rows {
		p := mcpPipeline{row: row}
		var cfg *config.Config
		var lerr error
		if row.HasConfig {
			cfg, lerr = config.LoadBytesForPaths([]byte(row.ConfigYAML))
		} else {
			cfg, lerr = config.LoadFileForPaths(row.ConfigPath)
		}
		if lerr != nil {
			p.cfgErr = "configuration cannot be read: " + web.MaskSecrets(lerr.Error())
		} else {
			p.cfg = cfg
		}
		out = append(out, p)
	}
	return out, nil
}

func (s pipelineMCPService) find(ctx context.Context, name string) (mcpPipeline, error) {
	ps, err := s.pipelines(ctx)
	if err != nil {
		return mcpPipeline{}, err
	}
	for _, p := range ps {
		if p.row.Name == name {
			return p, nil
		}
	}
	return mcpPipeline{}, mcp.ErrPipelineNotFound
}

// base is what the registry and the configuration say, without contacting the pipeline.
func (p mcpPipeline) base() mcp.Record {
	return mcpsvc.Base(mcpsvc.PipelineInfo{Name: p.row.Name, Origin: p.row.Origin, Tags: p.row.Tags, Systemd: p.row.SystemdUnit != "",
		MissingSince: p.row.MissingSince, Cfg: p.cfg, CfgErr: p.cfgErr})
}

// client returns the pipeline's admin client, or why there is none.
func (s pipelineMCPService) client(p mcpPipeline) (pipelineAdmin, string) {
	if p.cfg == nil {
		return nil, "configuration cannot be read"
	}
	if p.cfg.Observability.AdminSocket == "" {
		return nil, "no admin socket configured (observability.admin_socket)"
	}
	return s.dial(p.cfg.Observability.AdminSocket), ""
}

// unreachable explains a failed admin socket call without internals.
func unreachable(err error) string {
	msg := err.Error()
	switch {
	case strings.Contains(msg, "permission denied"):
		return "admin socket permission denied (run strand mcp as a user that may open the pipeline's socket)"
	case strings.Contains(msg, "no such file"), strings.Contains(msg, "connection refused"):
		return "not running (admin socket not answering)"
	case errors.Is(err, context.DeadlineExceeded):
		return "admin socket did not answer in time"
	}
	return "admin socket error: " + web.MaskSecrets(msg)
}

func (s pipelineMCPService) ListPipelines(ctx context.Context) ([]mcp.Record, error) {
	ps, err := s.pipelines(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]mcp.Record, len(ps))
	sem := make(chan struct{}, 8)
	var wg sync.WaitGroup
	for i, p := range ps {
		out[i] = p.base()
		c, why := s.client(p)
		if c == nil {
			out[i]["running"], out[i]["reason"] = false, why
			continue
		}
		wg.Add(1)
		go func(r mcp.Record, c pipelineAdmin) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			cctx, cancel := context.WithTimeout(ctx, s.timeout)
			defer cancel()
			top, err := c.Top(cctx)
			if err != nil || top == nil {
				r["running"] = false
				if err != nil {
					r["reason"] = unreachable(err)
				}
				return
			}
			r["running"] = true
			mcpsvc.AddTop(r, top, web.MaskSecrets)
		}(out[i], c)
	}
	wg.Wait()
	return out, ctx.Err()
}

func (s pipelineMCPService) GetPipeline(ctx context.Context, name string) (mcp.Record, error) {
	p, err := s.find(ctx, name)
	if err != nil {
		return nil, err
	}
	r := p.base()
	c, why := s.client(p)
	if c == nil {
		r["running"], r["reason"] = false, why
		return r, nil
	}
	cctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	top, err := c.Top(cctx)
	if err != nil || top == nil {
		r["running"] = false
		if err != nil {
			r["reason"] = unreachable(err)
		}
		return r, nil
	}
	r["running"] = true
	mcpsvc.AddTop(r, top, web.MaskSecrets)
	st, _ := c.Status(cctx)
	cp, _ := c.CheckpointShow(cctx)
	ts, terr := c.Tables(cctx)
	if terr != nil {
		ts = nil
	}
	ev, eerr := c.Events(cctx)
	if eerr != nil {
		ev = nil
	}
	mcpsvc.AddDetail(r, st, cp, ts, ev)
	return r, nil
}

func (s pipelineMCPService) live(ctx context.Context, name string) (pipelineAdmin, error) {
	p, err := s.find(ctx, name)
	if err != nil {
		return nil, err
	}
	c, why := s.client(p)
	if c == nil {
		return nil, &mcp.InvalidArgumentError{Msg: "pipeline " + name + ": " + why}
	}
	return c, nil
}

func (s pipelineMCPService) PipelineTables(ctx context.Context, name, state string, limit int) ([]mcp.Record, error) {
	c, err := s.live(ctx, name)
	if err != nil {
		return nil, err
	}
	cctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	ts, err := c.Tables(cctx)
	if err != nil {
		return nil, &mcp.InvalidArgumentError{Msg: "pipeline " + name + ": " + unreachable(err)}
	}
	return mcpsvc.Tables(ts, state, limit), nil
}

func (s pipelineMCPService) PipelineEvents(ctx context.Context, name, level string, limit int) ([]mcp.Record, error) {
	c, err := s.live(ctx, name)
	if err != nil {
		return nil, err
	}
	cctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	ev, err := c.Events(cctx)
	if err != nil {
		return nil, &mcp.InvalidArgumentError{Msg: "pipeline " + name + ": " + unreachable(err)}
	}
	return mcpsvc.Events(ev, level, limit, web.MaskSecrets), nil
}
