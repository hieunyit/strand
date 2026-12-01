// Package mcpsvc builds the records of Strand's read-only MCP tools, shared by the stdio server
// (`strand mcp`) and the HTTP endpoint of the Web console (/api/mcp): the backup catalog service and the
// pipeline records made from what a pipeline's admin socket reports. Nothing here contacts a pipeline or
// changes anything; records carry no passwords.
package mcpsvc

import (
	"context"
	"encoding/json"
	"errors"
	"sort"
	"strings"
	"time"

	"strand/internal/admin"
	"strand/internal/backup"
	"strand/internal/config"
	"strand/internal/mcp"
)

// Catalog is the backup catalog service of the MCP tools. Records omit bucket names, object keys,
// manifest locations, credentials and signed URLs.
type Catalog struct{ Catalog *backup.Catalog }

func (s Catalog) ListBackups(ctx context.Context, filters map[string]any) ([]mcp.Record, error) {
	f := backup.Filter{}
	if source, ok := filters["source"].(string); ok {
		f.Source = source
	}
	if engine, ok := filters["engine"].(string); ok {
		f.Engine = engine
	}
	if status, ok := filters["status"].(string); ok {
		f.Status = backup.Status(status)
	}
	if limit, ok := filters["limit"].(int); ok {
		f.Limit = limit
	}
	rows, err := s.Catalog.List(ctx, f)
	if err != nil {
		return nil, catalogErr(err)
	}
	result := make([]mcp.Record, 0, len(rows))
	for _, row := range rows {
		result = append(result, safeBackupRecord(row))
	}
	return result, nil
}

func (s Catalog) GetBackup(ctx context.Context, backupID string) (mcp.Record, error) {
	row, ok, err := s.Catalog.Get(ctx, backupID)
	if err != nil {
		return nil, catalogErr(err)
	}
	if !ok {
		return nil, mcp.ErrNotFound
	}
	return safeBackupRecord(row), nil
}

func (s Catalog) BackupStatus(ctx context.Context, backupID string) (mcp.Record, error) {
	row, ok, err := s.Catalog.Get(ctx, backupID)
	if err != nil {
		return nil, catalogErr(err)
	}
	if !ok {
		return nil, mcp.ErrNotFound
	}
	return mcp.Record{
		"id": row.ID, "status": row.Status, "created_at": row.CreatedAt,
		"verified_at": row.VerifiedAt, "expires_at": row.ExpiresAt, "legal_hold": row.LegalHold,
	}, nil
}

func safeBackupRecord(row backup.Record) mcp.Record {
	return mcp.Record{
		"id": row.ID, "source": row.Source, "engine": row.Engine,
		"tool": row.Tool, "tool_version": row.ToolVersion, "bytes": row.Bytes,
		"sha256": row.SHA256, "position": row.Position, "status": row.Status,
		"created_at": row.CreatedAt, "verified_at": row.VerifiedAt,
		"expires_at": row.ExpiresAt, "legal_hold": row.LegalHold,
	}
}

// catalogErr exposes validation messages (they contain only the caller's own input) and hides the rest.
func catalogErr(err error) error {
	if errors.Is(err, backup.ErrInvalid) {
		return &mcp.InvalidArgumentError{Msg: err.Error()}
	}
	return err
}

// Mask removes secrets from free text (a pipeline's log messages).
type Mask func(string) string

// PipelineInfo is what the registry knows about a pipeline, without contacting it.
type PipelineInfo struct {
	Name, Origin, Tags string
	Systemd            bool
	MissingSince       time.Time
	Cfg                *config.Config
	CfgErr             string
}

// Base is the record of a pipeline from its registry entry and configuration: source and target as
// user@host:port/db (no password), tags, mode, include patterns.
func Base(p PipelineInfo) mcp.Record {
	r := mcp.Record{"name": p.Name}
	if p.Origin != "" {
		r["origin"] = p.Origin
	}
	if p.Tags != "" {
		r["tags"] = strings.Split(p.Tags, ",")
	}
	r["mode"] = "background"
	if p.Systemd {
		r["mode"] = "systemd"
	}
	if !p.MissingSince.IsZero() {
		r["missing_since"] = p.MissingSince
	}
	if p.CfgErr != "" || p.Cfg == nil {
		r["config_error"] = p.CfgErr
		return r
	}
	c := p.Cfg
	r["source"] = mcp.Record{"kind": c.Source.Kind,
		"endpoint": config.Endpoint(c.Source.Kind, c.Source.DSN, c.Source.Host, c.Source.Port, c.Source.User, c.Source.Database)}
	r["target"] = mcp.Record{"kind": c.Target.Kind,
		"endpoint": config.Endpoint(c.Target.Kind, c.Target.DSN, c.Target.Host, c.Target.Port, c.Target.User, c.Target.Database)}
	if len(c.Tables.Include) > 0 {
		r["tables_include"] = c.Tables.Include
	}
	return r
}

// AddTop adds the live state of `top`: state, lag, throughput, zone, breaker, snapshot progress.
func AddTop(r mcp.Record, t *admin.TopInfo, mask Mask) {
	r["state"], r["lag_seconds"], r["throughput"], r["zone"], r["breaker_open"] = t.State, t.LagSeconds, t.Throughput, t.Zone, t.BreakerOpen
	if t.CDCState != "" {
		r["cdc_state"] = t.CDCState
	}
	if t.BreakerReason != "" {
		r["breaker_reason"] = mask(t.BreakerReason)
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
}

// AddDetail adds what get_pipeline reports beyond `top` (any of them may be nil).
func AddDetail(r mcp.Record, st *admin.StatusInfo, cp *admin.CheckpointResult, ts []admin.TableInfo, ev []admin.EventRecord) {
	if st != nil {
		r["process"] = mcp.Record{"started_at": st.StartedAt, "uptime_seconds": st.UptimeSeconds, "epoch": st.Epoch,
			"commit_order": st.CommitOrder, "workers": st.Workers, "paused": st.Paused, "snapshot_paused": st.SnapshotPaused,
			"applied_txns": st.AppliedTxns, "applied_rows": st.AppliedRows, "start_position": st.StartPosition,
			"governor": st.Governor}
	}
	if cp != nil {
		r["checkpoint"] = mcp.Record{"applied": cp.Applied, "epoch": cp.Epoch, "updated_at": cp.UpdatedAt}
	}
	if ts != nil {
		counts := map[string]int{}
		for _, t := range ts {
			counts[t.State]++
		}
		r["tables"] = mcp.Record{"total": len(ts), "by_state": counts}
	}
	if ev != nil {
		errs := 0
		for _, e := range ev {
			if strings.EqualFold(e.Level, "ERROR") {
				errs++
			}
		}
		r["recent_events"] = mcp.Record{"total": len(ev), "errors": errs}
	}
}

// Tables lists the tables in state ("" = all), at most limit.
func Tables(ts []admin.TableInfo, state string, limit int) []mcp.Record {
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
	return out
}

// Events lists the events of level ("" = all), newest first, at most limit, text masked.
func Events(ev []admin.EventRecord, level string, limit int, mask Mask) []mcp.Record {
	ev = append([]admin.EventRecord(nil), ev...)
	sort.SliceStable(ev, func(i, j int) bool { return ev[i].Time.After(ev[j].Time) })
	out := []mcp.Record{}
	for _, e := range ev {
		if level != "" && !strings.EqualFold(e.Level, level) {
			continue
		}
		if len(out) >= limit {
			break
		}
		r := mcp.Record{"time": e.Time, "level": e.Level, "message": mask(e.Message)}
		if len(e.Attrs) > 0 {
			attrs := make(map[string]string, len(e.Attrs))
			for k, v := range e.Attrs {
				attrs[k] = mask(v)
			}
			r["attrs"] = attrs
		}
		out = append(out, r)
	}
	return out
}

func asRecord(v any) mcp.Record {
	b, err := json.Marshal(v)
	if err != nil {
		return mcp.Record{}
	}
	var r mcp.Record
	_ = json.Unmarshal(b, &r)
	return r
}

// AuditArgs keeps the known tool arguments for an audit row (strings capped at 256 bytes) and counts the
// others.
func AuditArgs(args map[string]any) (known map[string]any, other int) {
	known = map[string]any{}
	for k, v := range args {
		switch k {
		case "source", "engine", "status", "limit", "backup_id", "pipeline", "state", "level":
			if s, ok := v.(string); ok && len(s) > 256 {
				v = s[:256]
			}
			known[k] = v
		default:
			other++
		}
	}
	return known, other
}
