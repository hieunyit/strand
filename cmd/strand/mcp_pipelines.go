package main

import (
	"context"
	"encoding/json"
	"errors"
	"sort"
	"strings"
	"sync"
	"time"

	"strand/internal/admin"
	"strand/internal/config"
	"strand/internal/mcp"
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
	r := mcp.Record{"name": p.row.Name, "origin": p.row.Origin}
	if p.row.Tags != "" {
		r["tags"] = strings.Split(p.row.Tags, ",")
	}
	mode := "background"
	if p.row.SystemdUnit != "" {
		mode = "systemd"
	}
	r["mode"] = mode
	if !p.row.MissingSince.IsZero() {
		r["missing_since"] = p.row.MissingSince
	}
	if p.cfgErr != "" {
		r["config_error"] = p.cfgErr
		return r
	}
	c := p.cfg
	r["source"] = mcp.Record{"kind": c.Source.Kind,
		"endpoint": config.Endpoint(c.Source.Kind, c.Source.DSN, c.Source.Host, c.Source.Port, c.Source.User, c.Source.Database)}
	r["target"] = mcp.Record{"kind": c.Target.Kind,
		"endpoint": config.Endpoint(c.Target.Kind, c.Target.DSN, c.Target.Host, c.Target.Port, c.Target.User, c.Target.Database)}
	if len(c.Tables.Include) > 0 {
		r["tables_include"] = c.Tables.Include
	}
	return r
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

func topRecord(t *admin.TopInfo) mcp.Record {
	r := mcp.Record{"state": t.State, "lag_seconds": t.LagSeconds, "throughput": t.Throughput, "zone": t.Zone,
		"breaker_open": t.BreakerOpen}
	if t.CDCState != "" {
		r["cdc_state"] = t.CDCState
	}
	if t.BreakerReason != "" {
		r["breaker_reason"] = web.MaskSecrets(t.BreakerReason)
	}
	if t.TablesTotal > 0 || t.Progress > 0 {
		snap := mcp.Record{"progress_pct": t.Progress, "eta_seconds": t.ETASeconds, "tables_done": t.TablesDone,
			"tables_total": t.TablesTotal, "rows_copied": t.SnapshotRows, "rows_estimate": t.SnapshotRowsTotal, "rows_per_second": t.SnapshotRate}
		if len(t.SnapshotTables) > 0 {
			snap["tables_running"] = t.SnapshotTables
		}
		r["snapshot"] = snap
	}
	if t.SlotWAL != nil {
		r["slot_wal"] = t.SlotWAL
	}
	return r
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
			for k, v := range topRecord(top) {
				r[k] = v
			}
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
	for k, v := range topRecord(top) {
		r[k] = v
	}
	if st, err := c.Status(cctx); err == nil && st != nil {
		r["process"] = mcp.Record{"started_at": st.StartedAt, "uptime_seconds": st.UptimeSeconds, "epoch": st.Epoch,
			"commit_order": st.CommitOrder, "workers": st.Workers, "paused": st.Paused, "snapshot_paused": st.SnapshotPaused,
			"applied_txns": st.AppliedTxns, "applied_rows": st.AppliedRows, "start_position": st.StartPosition,
			"governor": st.Governor}
	}
	if cp, err := c.CheckpointShow(cctx); err == nil && cp != nil {
		r["checkpoint"] = mcp.Record{"applied": cp.Applied, "epoch": cp.Epoch, "updated_at": cp.UpdatedAt}
	}
	if ts, err := c.Tables(cctx); err == nil {
		counts := map[string]int{}
		for _, t := range ts {
			counts[t.State]++
		}
		r["tables"] = mcp.Record{"total": len(ts), "by_state": counts}
	}
	if ev, err := c.Events(cctx); err == nil {
		errs := 0
		for _, e := range ev {
			if strings.EqualFold(e.Level, "ERROR") {
				errs++
			}
		}
		r["recent_events"] = mcp.Record{"total": len(ev), "errors": errs}
	}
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
	out := []mcp.Record{}
	for _, t := range ts {
		if state != "" && t.State != state {
			continue
		}
		if len(out) >= limit {
			break
		}
		out = append(out, asRecord(t))
	}
	return out, nil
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
	sort.SliceStable(ev, func(i, j int) bool { return ev[i].Time.After(ev[j].Time) })
	out := []mcp.Record{}
	for _, e := range ev {
		if level != "" && !strings.EqualFold(e.Level, level) {
			continue
		}
		if len(out) >= limit {
			break
		}
		r := mcp.Record{"time": e.Time, "level": e.Level, "message": web.MaskSecrets(e.Message)}
		if len(e.Attrs) > 0 {
			attrs := make(map[string]string, len(e.Attrs))
			for k, v := range e.Attrs {
				attrs[k] = web.MaskSecrets(v)
			}
			r["attrs"] = attrs
		}
		out = append(out, r)
	}
	return out, nil
}

// asRecord turns an admin reply struct into a record through its JSON form.
func asRecord(v any) mcp.Record {
	b, err := json.Marshal(v)
	if err != nil {
		return mcp.Record{}
	}
	var r mcp.Record
	_ = json.Unmarshal(b, &r)
	return r
}
