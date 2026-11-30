package web

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"strand/internal/admin"
	"strand/internal/web/store"
)

// Thao tác của M3 (docs/PLAN-WEB-UI.md §3). Mọi action đi qua apiAction: xác thực, CSRF, whitelist tên
// pipeline, confirm_name, audit "started" trước khi chạy. Ở đây chỉ kiểm tham số theo whitelist rồi gọi
// systemctl / lệnh `strand` (argv mảng, không shell) / admin socket. Điều kiện an toàn nằm ở CLI và pipeline,
// không cài lại ở đây.

// Tên action (dùng trong URL và audit).
const (
	ActStart          = "start"
	ActStop           = "stop"
	ActRestart        = "restart"
	ActEnable         = "enable"
	ActDisable        = "disable"
	ActPause          = "pause"
	ActPauseSnapshot  = "pause-snapshot"
	ActResume         = "resume"
	ActResumeSnapOnly = "resume-snapshot-only"
	ActThrottle       = "throttle"
	ActSnapshotAdd    = "snapshot-add"
	ActCheckpointShow = "checkpoint-show"
	ActRewind         = "checkpoint-rewind"
	ActVerify         = "verify"
	ActJobCancel      = "job-cancel"
	ActDelete         = "delete"
)

var (
	// schema.table: chữ, số, _ $ -, mỗi phần tối đa 64 ký tự, không bắt đầu bằng '-'.
	tableRE = regexp.MustCompile(`^[\p{L}\p{N}_$][\p{L}\p{N}_$-]{0,63}\.[\p{L}\p{N}_$][\p{L}\p{N}_$-]{0,63}$`)
	// Vị trí rewind: GTID set (uuid:1-5:7-9,uuid2:...) hoặc LSN X/Y; CLI/pipeline kiểm tiếp ngữ nghĩa.
	positionRE = regexp.MustCompile(`^[0-9A-Za-z_:,/.\s-]+$`)
	uintRE     = regexp.MustCompile(`^[0-9]{1,9}$`)
	rateRE     = regexp.MustCompile(`^[0-9]{1,6}(\.[0-9]{1,6})?$`)
)

const maxTablesPerCall = 200

// strandBinary: binary dùng cho tiến trình con (web.yaml strand_binary, mặc định chính binary đang chạy).
func (s *Server) strandBinary() string {
	if s.cfg.StrandBinary != "" {
		return s.cfg.StrandBinary
	}
	if exe, err := os.Executable(); err == nil {
		return exe
	}
	return "strand"
}

func exitCodeOf(err error) *int {
	var ec interface{ ExitCode() int }
	if errors.As(err, &ec) {
		n := ec.ExitCode()
		return &n
	}
	return nil
}

func zeroOr(err error) *int {
	if err == nil {
		z := 0
		return &z
	}
	return exitCodeOf(err)
}

func trimOut(b []byte) string {
	s := strings.TrimSpace(MaskSecrets(string(b)))
	const max = 2000
	if len(s) > max {
		s = s[len(s)-max:]
	}
	return s
}

func (s *Server) registerOps() {
	a := s.actions
	for _, v := range []string{ActStart, ActStop, ActRestart} {
		v := v
		a.Register(Action{Name: v, Run: func(ctx context.Context, srv *Server, req ActionRequest) (ActionResult, error) {
			startAt := ""
			if req.Args != nil {
				startAt = req.Args["start_at"]
			}
			return srv.runLifecycle(ctx, req.Pipeline, v, startAt)
		}})
	}
	for _, v := range []string{ActEnable, ActDisable} {
		v := v
		a.Register(Action{Name: v, Run: func(ctx context.Context, srv *Server, req ActionRequest) (ActionResult, error) {
			p := req.Pipeline
			if p.Mode() != ModeSystemd {
				return ActionResult{}, BadRequest("%s is only available for systemd-managed pipelines", v)
			}
			return srv.systemctl(ctx, v, p)
		}})
	}
	a.Register(Action{Name: ActPause, Run: func(ctx context.Context, srv *Server, req ActionRequest) (ActionResult, error) {
		var res *admin.PauseResult
		err := srv.adminCall(ctx, req.Pipeline, 30*time.Second, func(ctx context.Context, c *admin.Client) (e error) {
			res, e = c.Pause(ctx)
			return
		})
		if err != nil {
			return ActionResult{}, err
		}
		return ActionResult{Message: "pipeline paused; state " + res.State, Data: map[string]any{"state": res.State, "paused": res.Paused}}, nil
	}})
	a.Register(Action{Name: ActPauseSnapshot, Run: func(ctx context.Context, srv *Server, req ActionRequest) (ActionResult, error) {
		var res *admin.PauseResult
		err := srv.adminCall(ctx, req.Pipeline, 30*time.Second, func(ctx context.Context, c *admin.Client) (e error) {
			res, e = c.PauseSnapshot(ctx)
			return
		})
		if err != nil {
			return ActionResult{}, err
		}
		return ActionResult{Message: "snapshot paused, stream keeps running; state " + res.State, Data: map[string]any{"state": res.State}}, nil
	}})
	for _, snapOnly := range []bool{false, true} {
		snapOnly := snapOnly
		name := ActResume
		if snapOnly {
			name = ActResumeSnapOnly
		}
		a.Register(Action{Name: name, Run: func(ctx context.Context, srv *Server, req ActionRequest) (ActionResult, error) {
			var res *admin.ResumeResult
			err := srv.adminCall(ctx, req.Pipeline, 30*time.Second, func(ctx context.Context, c *admin.Client) (e error) {
				res, e = c.Resume(ctx, snapOnly)
				return
			})
			if err != nil {
				return ActionResult{}, err
			}
			return ActionResult{Message: "pipeline resumed; state " + res.State, Data: map[string]any{"state": res.State, "snapshot_only": res.SnapshotOnly}}, nil
		}})
	}
	a.Register(Action{Name: ActThrottle, Run: srvThrottle})
	a.Register(Action{Name: ActSnapshotAdd, Run: srvSnapshotAdd})
	a.Register(Action{Name: ActCheckpointShow, Run: func(ctx context.Context, srv *Server, req ActionRequest) (ActionResult, error) {
		var res *admin.CheckpointResult
		err := srv.adminCall(ctx, req.Pipeline, 15*time.Second, func(ctx context.Context, c *admin.Client) (e error) {
			res, e = c.CheckpointShow(ctx)
			return
		})
		if err != nil {
			return ActionResult{}, err
		}
		return ActionResult{Message: "checkpoint " + res.Applied, Data: map[string]any{"checkpoint": res}}, nil
	}})
	a.Register(Action{Name: ActRewind, ConfirmName: true, Run: func(ctx context.Context, srv *Server, req ActionRequest) (ActionResult, error) {
		to := strings.TrimSpace(req.Args["to"])
		if to == "" || len(to) > 8192 || !positionRE.MatchString(to) {
			return ActionResult{}, BadRequest("to must be a GTID set or LSN (letters, digits, : , - / . and whitespace only)")
		}
		var res *admin.CheckpointResult
		err := srv.adminCall(ctx, req.Pipeline, 120*time.Second, func(ctx context.Context, c *admin.Client) (e error) {
			res, e = c.CheckpointRewind(ctx, to)
			return
		})
		if err != nil {
			return ActionResult{}, err
		}
		return ActionResult{Message: "checkpoint rewound to " + res.RewoundTo, Data: map[string]any{"checkpoint": res}}, nil
	}})
	a.Register(Action{Name: ActVerify, Run: srvVerify})
	a.Register(Action{Name: ActJobCancel, Run: func(ctx context.Context, srv *Server, req ActionRequest) (ActionResult, error) {
		id := req.Args["job_id"]
		if !JobIDRE.MatchString(id) {
			return ActionResult{}, BadRequest("invalid job_id")
		}
		j, ok := srv.jobRunner().Get(id)
		if !ok || j.Pipeline != req.Pipeline.Name {
			return ActionResult{}, &ActionError{Status: 404, Msg: "unknown job for this pipeline"}
		}
		if err := srv.jobRunner().Cancel(id); err != nil {
			return ActionResult{}, Conflict("%v", err)
		}
		return ActionResult{Message: "cancel requested", JobID: id}, nil
	}})
	a.Register(Action{
		Name:        ActDelete,
		ConfirmName: true,
		Run: func(ctx context.Context, srv *Server, req ActionRequest) (ActionResult, error) {
			p := req.Pipeline
			if p == nil {
				return ActionResult{}, errors.New("pipeline is required")
			}
			if err := srv.stopBeforeDelete(ctx, p); err != nil {
				return ActionResult{}, err
			}
			if p.ConfigPath != "" {
				_ = os.Remove(p.ConfigPath)
				pattern := p.ConfigPath + ".bak.*"
				if matches, err := filepath.Glob(pattern); err == nil {
					for _, m := range matches {
						_ = os.Remove(m)
					}
				}
			}
			if p.EnvFile != "" {
				_ = os.Remove(p.EnvFile)
			}
			lp, pp := p.BgPaths()
			if lp != "" {
				_ = os.Remove(lp)
			}
			if pp != "" {
				_ = os.Remove(pp)
			}
			if sock := p.AdminSocket(); sock != "" {
				_ = os.Remove(sock)
			}
			if srv.cfg != nil && srv.cfg.StateDir != "" {
				statePipeDir := filepath.Join(srv.cfg.StateDir, "pipelines", p.Name)
				_ = os.RemoveAll(statePipeDir)
			}
			if err := srv.reg.RemovePipeline(p.Name); err != nil {
				return ActionResult{}, fmt.Errorf("remove pipeline from registry: %w", err)
			}
			srv.reg.Refresh(ctx)
			return ActionResult{Message: fmt.Sprintf("Pipeline %s deleted successfully", p.Name)}, nil
		},
	})
}

// adminCall gọi admin socket của pipeline; lỗi chuyển thành ActionError 502 với lời dễ hiểu.
func (s *Server) adminCall(ctx context.Context, p *Pipeline, timeout time.Duration, f func(ctx context.Context, c *admin.Client) error) error {
	sock := p.AdminSocket()
	if sock == "" {
		return BadRequest("%v", errNoSocket)
	}
	cctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	if err := f(cctx, admin.NewClient(sock)); err != nil {
		return &ActionError{Status: 502, Msg: notRunningMsg(err)}
	}
	return nil
}

func srvThrottle(ctx context.Context, srv *Server, req ActionRequest) (ActionResult, error) {
	v := strings.TrimSpace(req.Args["source_iops"])
	if !uintRE.MatchString(v) {
		return ActionResult{}, BadRequest("source_iops must be a positive integer")
	}
	n, _ := strconv.Atoi(v)
	if n < 1 || n > 10_000_000 {
		return ActionResult{}, BadRequest("source_iops must be between 1 and 10000000")
	}
	var res *admin.ThrottleResult
	err := srv.adminCall(ctx, req.Pipeline, 15*time.Second, func(ctx context.Context, c *admin.Client) (e error) {
		// Chỉ soft limit đổi được khi đang chạy (target IOPS chưa được thi hành ở pipeline).
		res, e = c.ThrottleSet(ctx, n, 0, true)
		return
	})
	if err != nil {
		return ActionResult{}, err
	}
	return ActionResult{Message: fmt.Sprintf("soft source IOPS set to %d (hard limit %d unchanged)", res.SourceIOPSSoft, res.SourceIOPSHard),
		Data: map[string]any{"source_iops_soft": res.SourceIOPSSoft, "source_iops_hard": res.SourceIOPSHard}}, nil
}

// parseTables gom `table` và `tables` (phân tách bằng dấu phẩy) thành danh sách đã kiểm whitelist.
func parseTables(args map[string]string) ([]string, error) {
	var out []string
	seen := map[string]bool{}
	for _, raw := range []string{args["table"], args["tables"]} {
		for _, t := range strings.Split(raw, ",") {
			t = strings.TrimSpace(t)
			if t == "" || seen[t] {
				continue
			}
			if !tableRE.MatchString(t) {
				return nil, BadRequest("invalid table %q: expected schema.table (letters, digits, _ $ -)", t)
			}
			seen[t] = true
			out = append(out, t)
		}
	}
	if len(out) == 0 {
		return nil, BadRequest("table is required (schema.table)")
	}
	if len(out) > maxTablesPerCall {
		return nil, BadRequest("too many tables (max %d)", maxTablesPerCall)
	}
	return out, nil
}

func srvSnapshotAdd(ctx context.Context, srv *Server, req ActionRequest) (ActionResult, error) {
	tables, err := parseTables(req.Args)
	if err != nil {
		return ActionResult{}, err
	}
	var done []string
	for _, t := range tables {
		t := t
		if err := srv.adminCall(ctx, req.Pipeline, 60*time.Second, func(ctx context.Context, c *admin.Client) error {
			return c.SnapshotAdd(ctx, t)
		}); err != nil {
			var ae *ActionError
			if errors.As(err, &ae) {
				ae.Msg = fmt.Sprintf("snapshot add %s: %s (started before the failure: %s)", t, ae.Msg, strings.Join(done, ", "))
			}
			return ActionResult{Data: map[string]any{"started": done}}, err
		}
		done = append(done, t)
		srv.invalidateSourceTables(req.Pipeline.Name)
	}
	return ActionResult{Message: "snapshot started for " + strings.Join(done, ", "), Data: map[string]any{"started": done}}, nil
}

// mongoCollRE is "database.collection" of a MongoDB pipeline (collection names may
// contain dots).
var mongoCollRE = regexp.MustCompile(`^[^\s./\\"$]{1,63}\.[^\s$\x00]{1,200}$`)

// srvVerifyMongo starts `strand verify` for a MongoDB pipeline: full or sample, over
// every collection or one "database.collection"; rate is the sample size per collection.
func srvVerifyMongo(ctx context.Context, srv *Server, req ActionRequest, argv []string) (ActionResult, error) {
	p := req.Pipeline
	mode := req.Args["mode"]
	if mode != "sample" && mode != "full" {
		return ActionResult{}, BadRequest("mode must be full or sample for a MongoDB pipeline")
	}
	if t := strings.TrimSpace(req.Args["table"]); t != "" {
		if !mongoCollRE.MatchString(t) {
			return ActionResult{}, BadRequest("invalid collection %q: expected database.collection", t)
		}
		argv = append(argv, "--table="+t)
	}
	if r := strings.TrimSpace(req.Args["rate"]); r != "" {
		n, err := strconv.Atoi(r)
		if mode != "sample" || err != nil || n < 1 || n > 1000000 {
			return ActionResult{}, BadRequest("sample size applies to sample verify and must be an integer between 1 and 1000000")
		}
		argv = append(argv, "--rate="+r)
	}
	switch strings.ToLower(strings.TrimSpace(req.Args["resume"])) {
	case "", "false", "0", "no":
	default:
		return ActionResult{}, BadRequest("resume does not apply to MongoDB pipelines")
	}
	srv.materialize(p.Name)
	env, err := p.Env()
	if err != nil {
		return ActionResult{}, &ActionError{Status: 500, Msg: "env_file: " + err.Error()}
	}
	id, err := srv.jobRunner().Start(ctx, JobSpec{Pipeline: p.Name, Kind: "verify", Args: argv, Env: env})
	if err != nil {
		var run *ErrJobRunning
		if errors.As(err, &run) {
			return ActionResult{}, Conflict("%v", err)
		}
		return ActionResult{}, &ActionError{Status: 502, Msg: err.Error()}
	}
	return ActionResult{Message: "verify " + mode + " job started", JobID: id}, nil
}

func srvVerify(ctx context.Context, srv *Server, req ActionRequest) (ActionResult, error) {
	p := req.Pipeline
	if srv.jobRunner() == nil {
		return ActionResult{}, &ActionError{Status: 500, Msg: "job runner not configured"}
	}
	mode := req.Args["mode"]
	argv := []string{"verify", "-c", p.ConfigPath, "--mode", mode}
	if p.Cfg != nil && p.Cfg.IsMongoDB() {
		return srvVerifyMongo(ctx, srv, req, argv)
	}
	switch mode {
	case "sample", "full", "delta":
	default:
		return ActionResult{}, BadRequest("mode must be sample, full or delta")
	}
	if t := strings.TrimSpace(req.Args["table"]); t != "" {
		if mode == "delta" {
			return ActionResult{}, BadRequest("table does not apply to delta verify (it checks the keys touched by CDC)")
		}
		if !tableRE.MatchString(t) {
			return ActionResult{}, BadRequest("invalid table %q: expected schema.table", t)
		}
		argv = append(argv, "--table="+t)
	} else if mode == "sample" {
		return ActionResult{}, BadRequest("table is required for sample verify")
	}
	if r := strings.TrimSpace(req.Args["rate"]); r != "" {
		if mode == "delta" {
			return ActionResult{}, BadRequest("rate does not apply to delta verify")
		}
		f, err := strconv.ParseFloat(r, 64)
		max := 100000.0
		if mode == "sample" {
			max = 1
		}
		if !rateRE.MatchString(r) || err != nil || f <= 0 || f > max {
			return ActionResult{}, BadRequest("rate must be a number in (0, %g] for %s verify", max, mode)
		}
		argv = append(argv, "--rate="+r)
	}
	switch strings.ToLower(strings.TrimSpace(req.Args["resume"])) {
	case "", "false", "0", "no":
	case "true", "1", "yes", "on":
		if mode != "full" {
			return ActionResult{}, BadRequest("resume applies to full verify only")
		}
		argv = append(argv, "--resume")
	default:
		return ActionResult{}, BadRequest("resume must be true or false")
	}
	if mode == "delta" {
		if sock := p.AdminSocket(); sock != "" {
			argv = append(argv, "--socket="+sock)
		}
	}
	srv.materialize(p.Name) // job đọc file cấu hình/.env: dựng lại từ DB trước (chế độ DB)
	env, err := p.Env()
	if err != nil {
		return ActionResult{}, &ActionError{Status: 500, Msg: "env_file: " + err.Error()}
	}
	id, err := srv.jobRunner().Start(ctx, JobSpec{Pipeline: p.Name, Kind: "verify", Args: argv, Env: env})
	if err != nil {
		var run *ErrJobRunning
		if errors.As(err, &run) {
			return ActionResult{}, Conflict("%v", err)
		}
		return ActionResult{}, &ActionError{Status: 502, Msg: err.Error()}
	}
	return ActionResult{Message: "verify " + mode + " job started", JobID: id}, nil
}

// ---- start / stop / restart ----

func (s *Server) runLifecycle(ctx context.Context, p *Pipeline, verb string, startAt ...string) (ActionResult, error) {
	if p.Mode() == ModeSystemd {
		if verb != ActStop {
			s.materialize(p.Name) // unit đọc file: dựng lại từ DB nếu thiếu/khác (chế độ DB)
		}
		return s.systemctl(ctx, verb, p)
	}
	if p.CfgErr != "" {
		return ActionResult{}, BadRequest("pipeline config is invalid: %s", p.CfgErr)
	}
	if verb != ActStop && len(startAt) > 0 && startAt[0] == "seed" {
		// Checked before a restart stops the pipeline: the seed manifest must be where the API keeps it.
		if _, err := os.Stat(s.seedManifestPath(p)); err != nil {
			return ActionResult{}, BadRequest("start_at seed needs the seed manifest at %s: run the seed plan through the API, or pass it there to strand seed apply --manifest", s.seedManifestPath(p))
		}
	}
	switch verb {
	case ActStart:
		res, err := s.bgStart(ctx, p, startAt...)
		if err == nil {
			s.setDesired(p, store.DesiredRunning)
		}
		return res, err
	case ActStop:
		res, err := s.bgStop(ctx, p)
		if err == nil {
			s.setDesired(p, store.DesiredStopped)
		}
		return res, err
	default: // restart
		res, err := s.bgStop(ctx, p)
		if err != nil {
			return res, err
		}
		res, err = s.bgStart(ctx, p, startAt...)
		if err == nil {
			s.setDesired(p, store.DesiredRunning)
		}
		return res, err
	}
}

// systemctlDeniedHint: gợi ý theo động từ khi systemctl thất bại. Gói cài quy tắc polkit
// (packaging/polkit/50-strand.rules) chỉ cho user strand start/stop/restart strand@*.service;
// enable/disable (manage-unit-files) không giới hạn được theo unit nên cố ý không cấp.
func systemctlDeniedHint(verb, unit, msg string) string {
	denied := strings.Contains(msg, "Interactive authentication required") || strings.Contains(msg, "Access denied")
	switch {
	case denied && (verb == "enable" || verb == "disable"):
		return fmt.Sprintf("enable/disable at boot is not delegated to the web user; run on the server: sudo systemctl %s %s", verb, unit)
	case denied:
		return "the web user is not allowed to manage this unit: install the polkit rule 50-strand.rules (shipped in the package; manual install: copy packaging/polkit/50-strand.rules to /etc/polkit-1/rules.d/), see docs/INSTALL.md 5.3"
	default:
		return "see the unit's journal: journalctl -u " + unit
	}
}

// systemctl start|stop|restart|enable|disable <unit>. Cần quyền của user đang chạy web (không dùng sudo/polkit).
func (s *Server) systemctl(ctx context.Context, verb string, p *Pipeline) (ActionResult, error) {
	out, err := s.reg.cmd.Run(withCmdTimeout(ctx, actionTimeout), "systemctl", verb, p.SystemdUnit)
	res := ActionResult{ExitCode: zeroOr(err)}
	if err != nil {
		msg := trimOut(out)
		if msg == "" {
			msg = err.Error()
		}
		return res, &ActionError{Status: 502, Msg: fmt.Sprintf("systemctl %s %s failed: %s (%s)", verb, p.SystemdUnit, msg, systemctlDeniedHint(verb, p.SystemdUnit, msg))}
	}
	res.Message = fmt.Sprintf("systemctl %s %s: ok", verb, p.SystemdUnit)
	s.reg.invalidateUnit(p.SystemdUnit)
	return res, nil
}

func (r *Registry) invalidateUnit(unit string) {
	r.unitMu.Lock()
	delete(r.unitCache, unit)
	r.unitMu.Unlock()
}

// runStrand chạy `<strand_binary> <args...>` với môi trường của env_file của pipeline, argv mảng, không shell.
func (s *Server) runStrand(ctx context.Context, p *Pipeline, args ...string) (string, *int, error) {
	s.materialize(p.Name) // chế độ DB: file cấu hình/.env được dựng lại từ DB nếu thiếu hoặc khác
	env, err := p.Env()
	if err != nil {
		return "", nil, &ActionError{Status: 500, Msg: "env_file: " + err.Error()}
	}
	cmd := exec.CommandContext(ctx, s.strandBinary(), args...)
	cmd.Env = append(os.Environ(), env...)
	var out bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &out
	runErr := cmd.Run()
	if len(args) > 0 && (args[0] == "validate" || args[0] == "plan") {
		output := strings.TrimSpace(MaskSecrets(out.String()))
		const limit = 16 * 1024
		if len(output) > limit {
			first, last := output[:limit/2], output[len(output)-limit/2:]
			if index := strings.LastIndexByte(first, '\n'); index >= 0 {
				first = first[:index]
			}
			if index := strings.IndexByte(last, '\n'); index >= 0 {
				last = last[index+1:]
			}
			output = first + "\n\n[... output shortened ...]\n\n" + last
		}
		return output, zeroOr(runErr), runErr
	}
	return trimOut(out.Bytes()), zeroOr(runErr), runErr
}

// bgStart: `strand sync -c <cfg> --background` (chế độ nền; tự tách khỏi web bằng setsid).
func (s *Server) bgStart(ctx context.Context, p *Pipeline, startAt ...string) (ActionResult, error) {
	args := []string{"sync", "-c", p.ConfigPath, "--background"}
	if len(startAt) > 0 && startAt[0] != "" {
		args = append(args, "--start-at="+startAt[0])
		if startAt[0] == "seed" {
			// Without it sync reads seed.json from its working directory.
			args = append(args, "--seed-manifest="+s.seedManifestPath(p))
		}
	}
	if p.LogFile != "" {
		args = append(args, "--log-file="+p.LogFile)
	}
	if p.PidFile != "" {
		args = append(args, "--pid-file="+p.PidFile)
	}
	out, code, err := s.runStrand(ctx, p, args...)
	res := ActionResult{ExitCode: code, Message: out}
	if err != nil {
		var ae *ActionError
		if errors.As(err, &ae) {
			return res, err
		}
		return res, &ActionError{Status: 502, Msg: fmt.Sprintf("strand sync --background failed: %s", firstNonEmpty(out, err.Error()))}
	}
	return res, nil
}

// bgStop: `strand stop -c <cfg>` (SIGTERM, chờ ghi checkpoint; mặc định tối đa 150 s).
func (s *Server) bgStop(ctx context.Context, p *Pipeline) (ActionResult, error) {
	defer s.beginWebStop(p.Name)() // dừng do web: không bị coi là "dừng ngoài web" (observed_stop.go)
	args := []string{"stop", "-c", p.ConfigPath}
	if p.PidFile != "" {
		args = append(args, "--pid-file="+p.PidFile)
	}
	out, code, err := s.runStrand(ctx, p, args...)
	res := ActionResult{ExitCode: code, Message: out}
	if err != nil {
		var ae *ActionError
		if errors.As(err, &ae) {
			return res, err
		}
		return res, &ActionError{Status: 502, Msg: fmt.Sprintf("strand stop failed: %s", firstNonEmpty(out, err.Error()))}
	}
	return res, nil
}

func firstNonEmpty(a ...string) string {
	for _, x := range a {
		if x != "" {
			return x
		}
	}
	return ""
}

// stopBeforeDelete stops the pipeline and proves it is gone before Delete removes its
// config, pid file, admin socket, state and registry row. Deleting a pipeline whose
// process still runs leaves an orphan that keeps replicating where the Web can no
// longer see or stop it, so any doubt refuses the delete (nothing is removed).
func (s *Server) stopBeforeDelete(ctx context.Context, p *Pipeline) error {
	// The stop must finish even if the HTTP client goes away.
	ctx = context.WithoutCancel(ctx)
	if p.Mode() == ModeSystemd || p.CfgErr == "" {
		if _, err := s.runLifecycle(ctx, p, ActStop); err != nil {
			return Conflict("pipeline %s was not deleted: stopping it failed: %v", p.Name, err)
		}
	}
	if p.Mode() == ModeSystemd {
		return nil
	}
	if p.PidFile != "" {
		if pid, ok, err := readPid(p.PidFile); err == nil && ok && strandSyncAlive(pid) {
			return Conflict("pipeline %s was not deleted: it is still running (pid %d); stop it first", p.Name, pid)
		}
	}
	if pid, ok := strandSyncUsingConfig(p.ConfigPath); ok {
		return Conflict("pipeline %s was not deleted: strand sync is still running with its config (pid %d); stop it first", p.Name, pid)
	}
	return nil
}

// strandSyncUsingConfig finds a live `strand ... sync -c <configPath>` process. It works
// without the pipeline's config, which may be invalid.
func strandSyncUsingConfig(configPath string) (int, bool) {
	if configPath == "" {
		return 0, false
	}
	want := filepath.Clean(configPath)
	if abs, err := filepath.Abs(want); err == nil {
		want = abs
	}
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return 0, false
	}
	for _, e := range entries {
		pid, err := strconv.Atoi(e.Name())
		if err != nil || pid <= 0 || pid == os.Getpid() {
			continue
		}
		cmdline, err := os.ReadFile(filepath.Join("/proc", e.Name(), "cmdline"))
		if err != nil || len(cmdline) == 0 {
			continue
		}
		args := strings.Split(strings.TrimRight(string(cmdline), "\x00"), "\x00")
		if !strings.Contains(filepath.Base(args[0]), "strand") || !slices.Contains(args[1:], "sync") {
			continue
		}
		cwd, _ := os.Readlink(filepath.Join("/proc", e.Name(), "cwd"))
		for i := 1; i < len(args); i++ {
			var v string
			switch a := args[i]; {
			case (a == "-c" || a == "--config") && i+1 < len(args):
				v = args[i+1]
			case strings.HasPrefix(a, "--config="):
				v = strings.TrimPrefix(a, "--config=")
			case strings.HasPrefix(a, "-c="):
				v = strings.TrimPrefix(a, "-c=")
			default:
				continue
			}
			if !filepath.IsAbs(v) && cwd != "" {
				v = filepath.Join(cwd, v)
			}
			if filepath.Clean(v) == want {
				return pid, true
			}
		}
	}
	return 0, false
}
