package web

import (
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Seed over /api/v2 (phase 4): `strand seed plan` (checks SD-1..SD-4 against a backup and writes the
// manifest) and `strand seed apply --print-only` (lists the restore steps) run as jobs. The real
// `seed apply` restores onto the target, overwriting its data, and can run a shell command
// (--restore-cmd), so it stays a CLI task on a host that can reach the target (docs/USAGE.md).

const (
	ActSeedCheck = "seed-check" // strand seed plan
	ActSeedSteps = "seed-steps" // strand seed apply --print-only
)

var (
	seedMySQLTypes = []string{"xtrabackup", "mydumper", "mysqldump", "clone"}
	seedPGTypes    = []string{"pgbackrest", "walg"}
	archRE         = regexp.MustCompile(`^[A-Za-z0-9_]{1,32}$`)
	labelRE        = regexp.MustCompile(`^[A-Za-z0-9_.:-]{1,128}$`)
	slotRE         = regexp.MustCompile(`^[a-z0-9_]{1,63}$`)
)

// v2SeedPlanRequest is the body of POST /pipelines/{name}/seed/plan.
type v2SeedPlanRequest struct {
	Type                     string   `json:"type" doc:"xtrabackup, mydumper, mysqldump or clone (MySQL source); pgbackrest or walg (PostgreSQL source)."`
	Backup                   string   `json:"backup" doc:"Path or URI of the backup, as seen from the Strand Web host."`
	SourceDSN                string   `json:"source_dsn,omitempty" doc:"Source DSN (gtid_purged, version). Passed to the job through its environment; never stored or logged."`
	TargetDSN                string   `json:"target_dsn,omitempty" doc:"Target DSN after the restore (checks P and the version). Environment only, as source_dsn."`
	SourceArch               string   `json:"source_arch,omitempty" doc:"CPU architecture of the server that made a physical backup (default: read from the source)."`
	ArchiveUntil             string   `json:"archive_until,omitempty" doc:"GTID set already in the binlog archive."`
	Tables                   []string `json:"tables,omitempty" doc:"schema.table names to seed (default: every table of the backup)."`
	AllowPrereleaseTool      bool     `json:"allow_prerelease_tool,omitempty"`
	DumpLog                  string   `json:"dump_log,omitempty" doc:"mydumper: path of its stderr log (checks the lock mode)."`
	AcceptUnverifiedLockMode bool     `json:"accept_unverified_lock_mode,omitempty"`
	Slot                     string   `json:"slot,omitempty" doc:"PostgreSQL: logical slot on the source; P is its consistent point."`
	BackupLabel              string   `json:"backup_label,omitempty" doc:"PostgreSQL: pgBackRest label / WAL-G backup name (default: the newest before P)."`
	ArchiveInfo              string   `json:"archive_info,omitempty" doc:"PostgreSQL: path of the WAL archive inventory JSON."`
	ToolVersion              string   `json:"tool_version,omitempty" doc:"PostgreSQL: tool version when the metadata lacks it (WAL-G)."`
	ETA                      string   `json:"eta,omitempty" doc:"PostgreSQL: expected restore time, e.g. 2h; the backup must not expire within it."`
	RetentionFull            int      `json:"retention_full,omitempty" doc:"PostgreSQL: number of FULL backups kept by the repository."`
	FullInterval             string   `json:"full_interval,omitempty" doc:"PostgreSQL: full backup period, e.g. 24h."`
}

// v2SeedManifest is the body of GET /pipelines/{name}/seed.
type v2SeedManifest struct {
	Path       string          `json:"path"`
	ModifiedAt time.Time       `json:"modified_at"`
	Manifest   json.RawMessage `json:"manifest"`
}

// seedManifestPath: where the API keeps the seed manifest of a pipeline.
func (s *Server) seedManifestPath(p *Pipeline) string {
	return filepath.Join(s.cfg.StateDir, "seed", p.Name, "seed.json")
}

func validPathArg(name, v string) error {
	if len(v) > 4096 || strings.IndexFunc(v, func(r rune) bool { return r < 0x20 || r == 0x7f }) >= 0 || strings.HasPrefix(v, "-") {
		return BadRequest("%s has invalid characters", name)
	}
	return nil
}

// seedPlanArgs builds argv and the secret environment of `strand seed plan` from the action arguments.
func (s *Server) seedPlanArgs(p *Pipeline, a map[string]string) (argv, env []string, err error) {
	if p.Cfg == nil {
		return nil, nil, BadRequest("pipeline config is not readable: %s", p.CfgErr)
	}
	kind := strings.TrimSpace(a["type"])
	switch strings.ToLower(p.Cfg.Source.Kind) {
	case "mysql", "mariadb":
		if !slices.Contains(seedMySQLTypes, kind) {
			return nil, nil, BadRequest("type must be one of %s for a MySQL source", strings.Join(seedMySQLTypes, ", "))
		}
	case "postgres", "postgresql", "pg":
		if !slices.Contains(seedPGTypes, kind) {
			return nil, nil, BadRequest("type must be one of %s for a PostgreSQL source", strings.Join(seedPGTypes, ", "))
		}
	default:
		return nil, nil, BadRequest("seeding from a backup is available for MySQL and PostgreSQL sources only")
	}
	backup := strings.TrimSpace(a["backup"])
	if backup == "" {
		return nil, nil, BadRequest("backup is required")
	}
	if err := validPathArg("backup", backup); err != nil {
		return nil, nil, err
	}
	argv = []string{"seed", "plan", "--type=" + kind, "--backup=" + backup, "--out=" + s.seedManifestPath(p)}
	for _, d := range []struct{ key, env string }{{"source_dsn", "STRAND_SEED_SOURCE_DSN"}, {"target_dsn", "STRAND_SEED_TARGET_DSN"}} {
		v := strings.TrimSpace(a[d.key])
		if v == "" {
			continue
		}
		if len(v) > 4096 || strings.IndexFunc(v, func(r rune) bool { return r < 0x20 || r == 0x7f }) >= 0 {
			return nil, nil, BadRequest("%s has invalid characters", d.key)
		}
		env = append(env, d.env+"="+v)
	}
	isPG := slices.Contains(seedPGTypes, kind)
	for _, o := range []struct {
		key, flag string
		re        *regexp.Regexp
		pgOnly    bool
		path      bool
	}{
		{key: "source_arch", flag: "source-arch", re: archRE},
		{key: "archive_until", flag: "archive-until", re: positionRE},
		{key: "dump_log", flag: "dump-log", path: true},
		{key: "slot", flag: "slot", re: slotRE, pgOnly: true},
		{key: "backup_label", flag: "backup-label", re: labelRE, pgOnly: true},
		{key: "archive_info", flag: "archive-info", path: true, pgOnly: true},
		{key: "tool_version", flag: "tool-version", re: labelRE, pgOnly: true},
		{key: "eta", flag: "eta", re: durRE, pgOnly: true},
		{key: "retention_full", flag: "retention-full", re: uintRE, pgOnly: true},
		{key: "full_interval", flag: "full-interval", re: durRE, pgOnly: true},
	} {
		v := strings.TrimSpace(a[o.key])
		if v == "" {
			continue
		}
		if o.pgOnly && !isPG {
			return nil, nil, BadRequest("%s applies to a PostgreSQL seed only", o.key)
		}
		if o.path {
			if err := validPathArg(o.key, v); err != nil {
				return nil, nil, err
			}
		} else if !o.re.MatchString(v) {
			return nil, nil, BadRequest("invalid %s", o.key)
		}
		argv = append(argv, "--"+o.flag+"="+v)
	}
	if t := strings.TrimSpace(a["tables"]); t != "" {
		tables, err := parseTables(map[string]string{"tables": t})
		if err != nil {
			return nil, nil, err
		}
		argv = append(argv, "--tables="+strings.Join(tables, ","))
	}
	for _, f := range []struct{ key, flag string }{{"allow_prerelease_tool", "allow-prerelease-tool"}, {"accept_unverified_lock_mode", "accept-unverified-lock-mode"}} {
		if truthyArg(a[f.key]) {
			argv = append(argv, "--"+f.flag)
		}
	}
	return argv, env, nil
}

func (s *Server) registerSeedAPI() {
	s.actions.Register(Action{Name: ActSeedCheck, SecretArgs: []string{"source_dsn", "target_dsn"}, Run: func(ctx context.Context, srv *Server, req ActionRequest) (ActionResult, error) {
		p := req.Pipeline
		argv, env, err := srv.seedPlanArgs(p, req.Args)
		if err != nil {
			return ActionResult{}, err
		}
		if err := os.MkdirAll(filepath.Dir(srv.seedManifestPath(p)), 0o700); err != nil {
			return ActionResult{}, &ActionError{Status: 500, Msg: "seed directory: " + err.Error()}
		}
		id, err := srv.startWizardJob(ctx, p, "seed-plan", argv, nil, env...)
		if err != nil {
			return ActionResult{}, err
		}
		return ActionResult{Message: "seed plan job started", JobID: id}, nil
	}})
	s.actions.Register(Action{Name: ActSeedSteps, Run: func(ctx context.Context, srv *Server, req ActionRequest) (ActionResult, error) {
		p := req.Pipeline
		path := srv.seedManifestPath(p)
		if _, err := os.Stat(path); err != nil {
			return ActionResult{}, &ActionError{Status: http.StatusNotFound, Msg: "no seed plan for this pipeline: run POST /api/v2/pipelines/" + p.Name + "/seed/plan first"}
		}
		id, err := srv.startWizardJob(ctx, p, "seed-steps", []string{"seed", "apply", "--manifest=" + path, "--print-only"}, nil)
		if err != nil {
			return ActionResult{}, err
		}
		return ActionResult{Message: "seed steps job started", JobID: id}, nil
	}})
}

func (s *Server) v2SeedRoutes() []v2Route {
	const tag = "Seed"
	return []v2Route{
		{Method: "GET", Path: "/pipelines/{name}/seed", Perm: PermAdmin, Tag: tag, Summary: "The seed manifest of the last seed plan",
			Response: v2SeedManifest{}, Errors: []int{404}, Handle: func(w http.ResponseWriter, r *http.Request, _ *Session) {
				p := s.v2Pipeline(w, r)
				if p == nil {
					return
				}
				path := s.seedManifestPath(p)
				st, err := os.Stat(path)
				if errors.Is(err, fs.ErrNotExist) {
					v2Err(w, http.StatusNotFound, "seed_plan_not_found", "no seed plan for this pipeline")
					return
				}
				raw, err2 := os.ReadFile(path)
				if err != nil || err2 != nil || !json.Valid(raw) {
					v2Err(w, http.StatusInternalServerError, "internal_error", "seed manifest unreadable")
					return
				}
				v2Write(w, http.StatusOK, v2SeedManifest{Path: path, ModifiedAt: st.ModTime().UTC(), Manifest: raw})
			}},
		asJob(v2Op(s, "seed/plan", ActSeedCheck, tag, "Check a backup for seeding (strand seed plan)",
			"Runs `strand seed plan` as a job: checks SD-1..SD-4 and writes the manifest read by GET /pipelines/{name}/seed. "+
				"Restoring the backup (`strand seed apply`) overwrites the target and stays a CLI task on a host that can reach it.",
			true, []int{409, 502},
			func(_ *http.Request, req v2SeedPlanRequest) (string, map[string]string, error) {
				for _, t := range req.Tables {
					if strings.Contains(t, ",") {
						return "", nil, BadRequest("invalid table %q: expected schema.table", t)
					}
				}
				args := map[string]string{"type": req.Type, "backup": req.Backup}
				v2Opt(args, "source_dsn", req.SourceDSN)
				v2Opt(args, "target_dsn", req.TargetDSN)
				v2Opt(args, "source_arch", req.SourceArch)
				v2Opt(args, "archive_until", req.ArchiveUntil)
				v2Opt(args, "tables", strings.Join(req.Tables, ","))
				v2Opt(args, "allow_prerelease_tool", v2Bool(req.AllowPrereleaseTool))
				v2Opt(args, "dump_log", req.DumpLog)
				v2Opt(args, "accept_unverified_lock_mode", v2Bool(req.AcceptUnverifiedLockMode))
				v2Opt(args, "slot", req.Slot)
				v2Opt(args, "backup_label", req.BackupLabel)
				v2Opt(args, "archive_info", req.ArchiveInfo)
				v2Opt(args, "tool_version", req.ToolVersion)
				v2Opt(args, "eta", req.ETA)
				if req.RetentionFull != 0 {
					args["retention_full"] = strconv.Itoa(req.RetentionFull)
				}
				v2Opt(args, "full_interval", req.FullInterval)
				return "", args, nil
			})),
		asJob(v2Op[struct{}](s, "seed/steps", ActSeedSteps, tag, "List the restore steps of the seed plan",
			"Runs `strand seed apply --print-only` on the manifest: the native restore commands to run on the target host. Nothing is restored.",
			false, []int{409, 502}, nil)),
	}
}
