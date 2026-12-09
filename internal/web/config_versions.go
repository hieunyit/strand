package web

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// Previous versions of a pipeline's config: every save keeps the replaced file as <config>.bak.<UTC time>
// on this host. The Settings card lists them and restores one through the same path as a save (validate,
// a backup of the current file, atomic write, metadata database). The YAML never leaves the server: the
// page shows which settings a restore would change.

var configVersionRE = regexp.MustCompile(`^[0-9]{8}T[0-9]{6}Z(-[0-9]{1,2})?$`)

const maxConfigVersions = 20

type ConfigVersion struct {
	ID    string    `json:"id"`
	Saved time.Time `json:"saved_at"`
	Bytes int64     `json:"bytes"`
	// Seq numbers the later saves within the same second (2, 3...); 0 for the first.
	Seq int `json:"seq,omitempty"`
}

// configVersions lists the backups of p's config, newest first.
func configVersions(p *Pipeline) []ConfigVersion {
	if p == nil || p.ConfigPath == "" {
		return nil
	}
	matches, _ := filepath.Glob(p.ConfigPath + ".bak.*")
	var out []ConfigVersion
	for _, m := range matches {
		id := strings.TrimPrefix(m, p.ConfigPath+".bak.")
		if !configVersionRE.MatchString(id) {
			continue
		}
		fi, err := os.Lstat(m)
		if err != nil || !fi.Mode().IsRegular() {
			continue
		}
		stamp, n, _ := strings.Cut(id, "-")
		at, err := time.Parse("20060102T150405Z", stamp)
		if err != nil {
			continue
		}
		seq, _ := strconv.Atoi(n)
		out = append(out, ConfigVersion{ID: id, Saved: at, Bytes: fi.Size(), Seq: seq})
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].Saved.Equal(out[j].Saved) {
			return out[i].Saved.After(out[j].Saved)
		}
		return out[i].Seq > out[j].Seq
	})
	if len(out) > maxConfigVersions {
		out = out[:maxConfigVersions]
	}
	return out
}

func readConfigVersion(p *Pipeline, id string) ([]byte, error) {
	if !configVersionRE.MatchString(id) {
		return nil, BadRequest("invalid version id")
	}
	path := p.ConfigPath + ".bak." + id
	fi, err := os.Lstat(path)
	if err != nil || !fi.Mode().IsRegular() {
		return nil, &ActionError{Status: http.StatusNotFound, Msg: "no such previous version"}
	}
	if fi.Size() > 1<<20 {
		return nil, BadRequest("the previous version is larger than 1 MiB")
	}
	return os.ReadFile(path)
}

// versionChanges: the form's settings that differ between the current config and b, and the number of
// other keys that differ.
func versionChanges(cur, b []byte) ([]settingChange, int) {
	var da, db yaml.Node
	_ = yaml.Unmarshal(cur, &da)
	_ = yaml.Unmarshal(b, &db)
	ra, _ := docMapping(&da)
	rb, _ := docMapping(&db)
	res := []settingChange{}
	covered := map[string]bool{}
	for i := range tuningDefs {
		d := &tuningDefs[i]
		covered[strings.Join(d.Path, ".")] = true
		if d.Kind == kMongoDBs {
			covered[d.Path[0]+".database"] = true
		}
		if !d.appliesTo(ra) && !d.appliesTo(rb) {
			continue
		}
		before, after := settingValueText(ra, d), settingValueText(rb, d)
		if before != after {
			res = append(res, settingChange{Key: d.Key, Section: d.section(), Label: d.Label, Before: before, After: after})
		}
	}
	leaves := func(root *yaml.Node) map[string]string {
		out := map[string]string{}
		if root == nil {
			return out
		}
		var keys []string
		leafKeys(root, "", &keys)
		for _, k := range keys {
			if covered[k] || coveredPrefix(covered, k) {
				continue
			}
			if n := lookupPath(root, strings.Split(k, ".")); n != nil {
				out[k] = nodeText(n)
			} else {
				out[k] = "?"
			}
		}
		return out
	}
	la, lb := leaves(ra), leaves(rb)
	other := 0
	for k, v := range la {
		if w, ok := lb[k]; !ok || w != v {
			other++
		}
	}
	for k := range lb {
		if _, ok := la[k]; !ok {
			other++
		}
	}
	return res, other
}

func (s *Server) apiConfigVersions(w http.ResponseWriter, r *http.Request, _ *Session) {
	p := s.reg.Get(r.PathValue("name"))
	if p == nil {
		writeErr(w, http.StatusNotFound, "unknown pipeline")
		return
	}
	v := configVersions(p)
	if v == nil {
		v = []ConfigVersion{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"versions": v})
}

type configRestoreResult struct {
	OK           bool            `json:"ok"`
	DryRun       bool            `json:"dry_run,omitempty"`
	Version      string          `json:"version"`
	Changes      []settingChange `json:"changes"`
	OtherChanges int             `json:"other_changes"`
	Valid        *bool           `json:"valid,omitempty"`
	Output       string          `json:"output,omitempty"`
	Backup       string          `json:"backup,omitempty"`
	Restarted    bool            `json:"restarted"`
	Message      string          `json:"message"`
}

func (s *Server) apiConfigRestore(w http.ResponseWriter, r *http.Request, _ *Session) {
	p := s.reg.Get(r.PathValue("name"))
	if p == nil {
		writeErr(w, http.StatusNotFound, "unknown pipeline")
		return
	}
	var req struct {
		DryRun       bool   `json:"dry_run"`
		Restart      bool   `json:"restart"`
		Force        bool   `json:"force"`
		BaseRevision string `json:"base_revision"`
	}
	r.Body = http.MaxBytesReader(w, r.Body, 1<<16)
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid request body")
		return
	}
	res, err := s.restoreConfigVersion(r.Context(), p, r.PathValue("id"), req.DryRun, req.Restart, req.Force, req.BaseRevision, s.clientIP(r))
	if err != nil {
		var ae *ActionError
		if errors.As(err, &ae) {
			writeErr(w, ae.Status, ae.Msg)
			return
		}
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) restoreConfigVersion(ctx context.Context, p *Pipeline, id string, dry, restart, force bool, base, ip string) (*configRestoreResult, error) {
	s.configEditMu.Lock()
	defer s.configEditMu.Unlock()
	if p.ConfigPath == "" {
		return nil, errors.New("pipeline has no config path")
	}
	old, err := readConfigVersion(p, id)
	if err != nil {
		return nil, err
	}
	s.materialize(p.Name)
	cur := s.getOriginalConfig(p)
	if len(cur) == 0 {
		if cur, err = os.ReadFile(p.ConfigPath); err != nil {
			return nil, fmt.Errorf("read config: %w", err)
		}
	}
	if base != "" && base != settingsRevision(cur) {
		return nil, Conflict("the configuration changed since this page was loaded: reload the page and try again")
	}
	res := &configRestoreResult{OK: true, DryRun: dry, Version: id}
	res.Changes, res.OtherChanges = versionChanges(cur, old)
	if string(old) == string(cur) {
		res.Message = "This version is the same as the current configuration"
		return res, nil
	}
	if dry {
		vr, err := s.validateConfigContent(ctx, p, string(old))
		if err != nil {
			return nil, err
		}
		res.Valid, res.Output, res.OK = &vr.Valid, vr.Output, vr.Valid
		res.Message = "Preview only, nothing was written"
		return res, nil
	}
	sr, err := s.saveConfigContentLocked(ctx, p, string(old), restart, force, ip)
	if err != nil {
		return nil, err
	}
	res.Backup, res.Restarted = sr.Backup, sr.Restarted
	res.Message = "Previous version restored; the replaced configuration was kept as a new previous version."
	if sr.Restarted {
		res.Message += " The pipeline was restarted."
	}
	zero := 0
	_ = s.audit.Log(AuditEntry{IP: ip, Action: "config.restore", Pipeline: p.Name, Result: "ok", ExitCode: &zero,
		Detail: map[string]any{"version": id, "backup": sr.Backup, "restarted": sr.Restarted}})
	return res, nil
}
