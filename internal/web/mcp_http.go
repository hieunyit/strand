package web

import (
	"context"
	"fmt"
	"net/http"

	"strand/internal/mcp"
	"strand/internal/mcpsvc"
)

// /api/mcp is the console's MCP endpoint (Streamable HTTP, stateless): an MCP client anywhere connects with
// a Bearer API token (or a signed-in session with its CSRF token). The tools are the read-only allowlist of
// internal/mcp; the backup tools read the catalog and the pipeline tools read the sampler's latest sample
// (the console polls every pipeline's admin socket), so the caller needs no access to the pipeline hosts,
// sockets or metadata database. Every call is audited as mcp.<tool> under the caller's name.

func (s *Server) mcpHTTP() http.Handler {
	h := mcp.HTTPHandler(func(r *http.Request) mcp.HTTPServices {
		sess, _ := r.Context().Value(mcpSessionKey{}).(*Session)
		var backups mcp.BackupService
		if s.backups != nil {
			backups = mcpsvc.Catalog{Catalog: s.backups}
		}
		return mcp.HTTPServices{Backups: backups, Options: []mcp.Option{
			mcp.WithPipelines(webPipelines{s: s}),
			mcp.WithAuditor(webMCPAuditor{s: s, r: r, sess: sess}),
		}}
	})
	return s.auth(true, func(w http.ResponseWriter, r *http.Request, sess *Session) {
		h.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), mcpSessionKey{}, sess)))
	})
}

type mcpSessionKey struct{}

// webMCPAuditor writes one audit row per tool call with the caller's name and the transport.
type webMCPAuditor struct {
	s    *Server
	r    *http.Request
	sess *Session
}

func (a webMCPAuditor) Audit(_ context.Context, tool string, args map[string]any, result string) error {
	known, other := mcpsvc.AuditArgs(args)
	detail := map[string]any{"arguments": known, "transport": "http"}
	if other > 0 {
		detail["unrecognised_arguments"] = other
	}
	user := ""
	if a.sess != nil {
		user = a.sess.Username
		if a.sess.TokenID != 0 {
			detail["token_id"] = a.sess.TokenID
		}
	}
	if a.s.audit == nil {
		return fmt.Errorf("audit log unavailable")
	}
	return a.s.audit.Log(AuditEntry{IP: a.s.clientIP(a.r), User: user, Action: "mcp." + tool, Result: result, Detail: detail})
}

// webPipelines answers the pipeline tools from the registry and the sampler's latest sample.
type webPipelines struct{ s *Server }

func (w webPipelines) record(p *Pipeline) mcp.Record {
	info := mcpsvc.PipelineInfo{Name: p.Name, Origin: p.Origin, Tags: p.Tags, Systemd: p.SystemdUnit != "", Cfg: p.Cfg, CfgErr: p.CfgErr}
	if p.CfgErr != "" {
		info.CfgErr = "configuration cannot be read: " + MaskSecrets(p.CfgErr)
	}
	r := mcpsvc.Base(info)
	sn := w.s.Sampler().Latest(p.Name)
	if sn == nil {
		r["running"], r["reason"] = false, "not sampled yet"
		return r
	}
	r["sampled_at"], r["console_state"] = sn.At, sn.State
	r["running"] = sn.Runtime.Running || sn.Reachable
	if sn.Top == nil {
		reason := sn.PollErr
		if reason == "" {
			reason = "not running"
		}
		r["reason"] = MaskSecrets(reason)
		if sn.Runtime.LastError != "" {
			r["last_error"] = MaskSecrets(sn.Runtime.LastError)
		}
		return r
	}
	if sn.Stale {
		r["stale"], r["last_ok"] = true, sn.LastOK
	}
	mcpsvc.AddTop(r, sn.Top, MaskSecrets)
	return r
}

func (w webPipelines) ListPipelines(ctx context.Context) ([]mcp.Record, error) {
	ps := w.s.reg.List()
	out := make([]mcp.Record, 0, len(ps))
	for _, p := range ps {
		out = append(out, w.record(p))
	}
	return out, ctx.Err()
}

func (w webPipelines) GetPipeline(_ context.Context, name string) (mcp.Record, error) {
	p := w.s.reg.Get(name)
	if p == nil {
		return nil, mcp.ErrPipelineNotFound
	}
	r := w.record(p)
	if sn := w.s.Sampler().Latest(name); sn != nil && sn.Top != nil {
		mcpsvc.AddDetail(r, sn.Status, sn.Checkpoint, sn.Tables, sn.Events)
	}
	return r, nil
}

// live returns the latest sample of a pipeline that answered its admin socket.
func (w webPipelines) live(name string) (*Snap, error) {
	if w.s.reg.Get(name) == nil {
		return nil, mcp.ErrPipelineNotFound
	}
	sn := w.s.Sampler().Latest(name)
	if sn == nil || sn.Top == nil {
		return nil, &mcp.InvalidArgumentError{Msg: "pipeline " + name + ": not running (no live data)"}
	}
	return sn, nil
}

func (w webPipelines) PipelineTables(_ context.Context, name, state string, limit int) ([]mcp.Record, error) {
	sn, err := w.live(name)
	if err != nil {
		return nil, err
	}
	if sn.TablesErr != "" && sn.Tables == nil {
		return nil, &mcp.InvalidArgumentError{Msg: "pipeline " + name + ": tables unavailable: " + MaskSecrets(sn.TablesErr)}
	}
	return mcpsvc.Tables(sn.Tables, state, limit), nil
}

func (w webPipelines) PipelineEvents(_ context.Context, name, level string, limit int) ([]mcp.Record, error) {
	sn, err := w.live(name)
	if err != nil {
		return nil, err
	}
	if sn.EventsErr != "" && sn.Events == nil {
		return nil, &mcp.InvalidArgumentError{Msg: "pipeline " + name + ": events unavailable: " + MaskSecrets(sn.EventsErr)}
	}
	return mcpsvc.Events(sn.Events, level, limit, MaskSecrets), nil
}
