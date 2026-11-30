package web

import (
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
)

// Pipeline operations of /api/v2 (phase 2): throttle, snapshot add, checkpoint rewind, verify, doctor, plan,
// schema, objects, export, and the repair and promote workflows. Every operation runs the same registered
// action as the console button and POST /api/v1/pipelines/{name}/actions/{action}: same checks, same audit
// line, same job. The typed body is turned into the action arguments; the action validates them.

// v2ThrottleRequest is the body of POST /pipelines/{name}/throttle.
type v2ThrottleRequest struct {
	SourceIOPS int `json:"source_iops" doc:"Soft limit of source read IOPS, 1..10000000. The hard limit of the config is unchanged."`
}

// v2SnapshotAddRequest is the body of POST /pipelines/{name}/snapshots.
type v2SnapshotAddRequest struct {
	Tables []string `json:"tables" doc:"schema.table names (at most 200), snapshotted one by one in this order."`
}

// v2RewindRequest is the body of POST /pipelines/{name}/checkpoint/rewind.
type v2RewindRequest struct {
	To      string `json:"to" doc:"GTID set (MySQL) or LSN (PostgreSQL) to rewind the checkpoint to."`
	Confirm string `json:"confirm" doc:"Must repeat the pipeline name."`
}

// v2VerifyRequest is the body of POST /pipelines/{name}/verify.
type v2VerifyRequest struct {
	Mode   string   `json:"mode" doc:"sample, full or delta (MySQL/PostgreSQL); full or sample (MongoDB)."`
	Table  string   `json:"table,omitempty" doc:"schema.table (MongoDB: database.collection). Required for sample verify of MySQL/PostgreSQL; not allowed with delta."`
	Rate   *float64 `json:"rate,omitempty" doc:"sample: fraction of rows in (0, 1]; full: rows per second; MongoDB sample: documents per collection."`
	Resume bool     `json:"resume,omitempty" doc:"full verify only: continue the previous run."`
}

// v2SchemaDiffRequest is the body of POST /pipelines/{name}/schema/diff.
type v2SchemaDiffRequest struct {
	All bool `json:"all,omitempty" doc:"Compare every table, not only the tables with pending changes."`
}

// v2SchemaApproveRequest is the body of POST /pipelines/{name}/schema/changes/{id}/approve.
type v2SchemaApproveRequest struct {
	DryRun  bool   `json:"dry_run,omitempty" doc:"Show the DDL that would run on the target; nothing changes."`
	Confirm string `json:"confirm,omitempty" doc:"Must repeat the pipeline name (not needed with dry_run)."`
}

// v2ObjectsApplyRequest is the body of POST /pipelines/{name}/objects/apply.
type v2ObjectsApplyRequest struct {
	Phase   string `json:"phase" doc:"pre (routines, views), post (triggers, events) or users."`
	Confirm string `json:"confirm" doc:"Must repeat the pipeline name."`
}

// v2ExportRequest is the body of POST /pipelines/{name}/export.
type v2ExportRequest struct {
	Out string `json:"out,omitempty" doc:"Directory under <state_dir>/exports (default: <state_dir>/exports/<pipeline>)."`
}

// v2RepairBeginRequest is the body of POST /pipelines/{name}/repair/begin.
type v2RepairBeginRequest struct {
	LagThreshold *float64 `json:"lag_threshold,omitempty" doc:"Seconds of lag under which the pipeline counts as caught up (default 5, max 3600)."`
	Table        string   `json:"table,omitempty" doc:"Repair only this schema.table."`
	Confirm      string   `json:"confirm" doc:"Must repeat the pipeline name."`
}

// v2ConfirmOnly is the body of operations that only need the pipeline name repeated.
type v2ConfirmOnly struct {
	Confirm string `json:"confirm" doc:"Must repeat the pipeline name."`
}

// v2PromoteRequest is the body of POST /pipelines/{name}/promote/plan, /run and /failover.
type v2PromoteRequest struct {
	TargetUser        string           `json:"target_user,omitempty" doc:"Account for the target (e.g. strand_admin) on the server of the pipeline's configuration. Empty: the pipeline's own account, which usually lacks the privileges (the plan checks them)."`
	TargetPassword    string           `json:"target_password,omitempty" doc:"Password of target_user (or a new password for the pipeline's target account). Passed to the job through its environment; never stored or logged."`
	FenceUser         string           `json:"fence_user,omitempty" doc:"Account for the source that is fenced, on the server of the pipeline's configuration. Empty: the pipeline's own account."`
	FencePassword     string           `json:"fence_password,omitempty" doc:"Password of fence_user. Passed to the job through its environment; never stored or logged."`
	TargetDSN         string           `json:"target_dsn,omitempty" doc:"Full DSN of another target server than the configured one; replaces target_user/target_password. Passed to the job through its environment; never stored or logged."`
	FenceDSN          string           `json:"fence_dsn,omitempty" doc:"Full DSN of another source server to fence than the configured one; replaces fence_user/fence_password. Never stored or logged."`
	CatchupTimeout    string           `json:"catchup_timeout,omitempty" doc:"Go duration, e.g. 10m."`
	FenceTimeout      string           `json:"fence_timeout,omitempty" doc:"Go duration."`
	PeakRate          *float64         `json:"peak_rate,omitempty" doc:"Peak sequence use per second, for the sequence margin."`
	SyncInterval      *float64         `json:"sync_interval,omitempty" doc:"Seconds between sequence syncs, for the sequence margin."`
	AppRole           string           `json:"app_role,omitempty" doc:"PostgreSQL target: comma-separated application roles."`
	SourceAppRoles    string           `json:"source_app_roles,omitempty" doc:"Comma-separated application roles of the source (set NOLOGIN by the fence)."`
	Schemas           string           `json:"schemas,omitempty" doc:"PostgreSQL target: comma-separated application schemas."`
	ObjectsPost       bool             `json:"objects_post,omitempty" doc:"MySQL target: create triggers and enable events after the cutover."`
	OverrideSequences map[string]int64 `json:"override_sequences,omitempty" doc:"Sequence name to the value to set, instead of the computed one."`
	Confirm           string           `json:"confirm,omitempty" doc:"run and failover: must repeat the pipeline name."`
	ConfirmAgain      string           `json:"confirm_again,omitempty" doc:"failover: must repeat the pipeline name a second time."`
}

// v2RollbackRequest is the body of POST /pipelines/{name}/promote/rollback.
type v2RollbackRequest struct {
	TargetUser     string `json:"target_user,omitempty" doc:"Account for the configured target server. Empty: the pipeline's own account."`
	TargetPassword string `json:"target_password,omitempty" doc:"Password of target_user. Passed through the job environment; never stored or logged."`
	FenceUser      string `json:"fence_user,omitempty" doc:"Account for the configured source server whose fence is lifted. Empty: the pipeline's own account."`
	FencePassword  string `json:"fence_password,omitempty" doc:"Password of fence_user. Passed through the job environment; never stored or logged."`
	TargetDSN      string `json:"target_dsn,omitempty" doc:"Full DSN of another target server than the configured one. Passed through the job environment; never stored or logged."`
	FenceDSN       string `json:"fence_dsn,omitempty" doc:"Full DSN of another source server than the configured one, to lift its fence."`
	AppRole        string `json:"app_role,omitempty" doc:"PostgreSQL target: application roles whose sessions are ended."`
	Schemas        string `json:"schemas,omitempty" doc:"PostgreSQL target: application schemas."`
	SourceAppRoles string `json:"source_app_roles,omitempty" doc:"Source roles to LOGIN again."`
	Force          bool   `json:"force,omitempty" doc:"Roll back although the target took writes since the promote (only after a refusal). Those writes stay on the target only."`
	Confirm        string `json:"confirm" doc:"Must repeat the pipeline name."`
	ConfirmAgain   string `json:"confirm_again,omitempty" doc:"force: must repeat the pipeline name a second time."`
}

// v2Op declares POST /pipelines/{name}/<path>, running action act (chosen from the body by pick when set) with
// arguments built from a body of type T. hasBody false: the operation takes no body.
func v2Op[T any](s *Server, path, act, tag, summary, desc string, hasBody bool, errs []int,
	build func(r *http.Request, req T) (string, map[string]string, error)) v2Route {
	perm, ok := ActionPermissions[act]
	if !ok {
		perm = PermAdmin
	}
	var zero T
	rt := v2Route{Method: "POST", Path: "/pipelines/{name}/" + path, Perm: perm, Tag: tag, Summary: summary, Description: desc,
		Response: ActionResult{}, Errors: append([]int{400, 404}, errs...)}
	if hasBody {
		rt.Request = zero
	}
	rt.Handle = func(w http.ResponseWriter, r *http.Request, sess *Session) {
		p := s.v2Pipeline(w, r)
		if p == nil {
			return
		}
		var req T
		if hasBody && !v2Decode(w, r, &req, true) {
			return
		}
		a, args := act, map[string]string{}
		if build != nil {
			name, built, err := build(r, req)
			if err != nil {
				v2ErrFrom(w, err, http.StatusBadRequest)
				return
			}
			if name != "" {
				a = name
			}
			args = built
		}
		s.v2RunAction(w, r, sess, p, a, args)
	}
	return rt
}

// asJob documents an operation that starts a job: 202, the job in the body and its URL in Location.
func asJob(rt v2Route) v2Route {
	rt.Status, rt.Response = http.StatusAccepted, v2JobAccepted{}
	return rt
}

// v2Opt sets args[k] when v is not empty.
func v2Opt(args map[string]string, k, v string) {
	if v != "" {
		args[k] = v
	}
}

func v2Float(f *float64) string {
	if f == nil {
		return ""
	}
	return strconv.FormatFloat(*f, 'f', -1, 64)
}

func v2Bool(b bool) string {
	if b {
		return "true"
	}
	return ""
}

func (s *Server) v2OpsRoutes() []v2Route {
	const (
		tagOps     = "Pipeline operations"
		tagSchema  = "Schema and objects"
		tagRepair  = "Repair"
		tagPromote = "Promote"
	)
	job := []int{409, 502}
	none := func(*http.Request, struct{}) (string, map[string]string, error) { return "", nil, nil }
	promoteArgs := func(req v2PromoteRequest) map[string]string {
		args := map[string]string{}
		v2Opt(args, "target_dsn", req.TargetDSN)
		v2Opt(args, "fence_dsn", req.FenceDSN)
		v2Opt(args, "target_user", req.TargetUser)
		v2Opt(args, "target_password", req.TargetPassword)
		v2Opt(args, "fence_user", req.FenceUser)
		v2Opt(args, "fence_password", req.FencePassword)
		v2Opt(args, "catchup_timeout", req.CatchupTimeout)
		v2Opt(args, "fence_timeout", req.FenceTimeout)
		v2Opt(args, "peak_rate", v2Float(req.PeakRate))
		v2Opt(args, "sync_interval", v2Float(req.SyncInterval))
		v2Opt(args, "app_role", req.AppRole)
		v2Opt(args, "source_app_roles", req.SourceAppRoles)
		v2Opt(args, "schemas", req.Schemas)
		v2Opt(args, "objects_post", v2Bool(req.ObjectsPost))
		if len(req.OverrideSequences) > 0 {
			b, _ := json.Marshal(req.OverrideSequences)
			args["override_sequences"] = string(b)
		}
		v2Opt(args, "confirm_name", req.Confirm)
		v2Opt(args, "confirm_name2", req.ConfirmAgain)
		return args
	}
	wizard := func(kind, tag, summary, desc string) v2Route {
		return v2Route{Method: "GET", Path: "/pipelines/{name}/" + kind, Perm: PermRead, Tag: tag, Summary: summary, Description: desc,
			Response: map[string]any{}, Errors: []int{404},
			Handle: func(w http.ResponseWriter, r *http.Request, _ *Session) {
				p := s.v2Pipeline(w, r)
				if p == nil {
					return
				}
				v, err := s.wizardView(r.Context(), p, kind)
				if err != nil {
					v2Err(w, http.StatusInternalServerError, "internal_error", err.Error())
					return
				}
				v2Write(w, http.StatusOK, v)
			}}
	}

	return []v2Route{
		v2Op(s, "throttle", ActThrottle, tagOps, "Change the source read limit",
			"Sets the soft source IOPS limit of the running pipeline through its admin socket.", true, []int{502},
			func(_ *http.Request, req v2ThrottleRequest) (string, map[string]string, error) {
				return "", map[string]string{"source_iops": strconv.Itoa(req.SourceIOPS)}, nil
			}),
		v2Op(s, "snapshots", ActSnapshotAdd, tagOps, "Add tables to the pipeline (snapshot, then CDC)",
			"Each table is snapshotted while CDC keeps running. On a failure the response names the tables already started.", true, []int{502},
			func(_ *http.Request, req v2SnapshotAddRequest) (string, map[string]string, error) {
				for _, t := range req.Tables {
					if strings.Contains(t, ",") {
						return "", nil, BadRequest("invalid table %q: expected schema.table", t)
					}
				}
				return "", map[string]string{"tables": strings.Join(req.Tables, ",")}, nil
			}),
		v2Op(s, "checkpoint/rewind", ActRewind, tagOps, "Rewind the checkpoint",
			"Moves the applied position back so CDC replays from `to`. The pipeline must be running (admin socket).", true, []int{502},
			func(_ *http.Request, req v2RewindRequest) (string, map[string]string, error) {
				return "", map[string]string{"to": req.To, "confirm_name": req.Confirm}, nil
			}),
		asJob(v2Op(s, "verify", ActVerify, tagOps, "Verify target rows against the source",
			"Starts `strand verify` as a job (202, `Location` is the job). MySQL/PostgreSQL: `sample`, `full` or `delta`; MongoDB: `full` or `sample`.", true, job,
			func(_ *http.Request, req v2VerifyRequest) (string, map[string]string, error) {
				args := map[string]string{"mode": req.Mode}
				v2Opt(args, "table", req.Table)
				v2Opt(args, "rate", v2Float(req.Rate))
				v2Opt(args, "resume", v2Bool(req.Resume))
				return "", args, nil
			})),
		{Method: "POST", Path: "/pipelines/{name}/doctor", Perm: PermAdmin, Tag: tagOps, Summary: "Run strand doctor",
			Description: "Checks the source, target and config (grants, binlog/WAL settings, keys) and returns the report.",
			Response:    map[string]any{}, Errors: []int{404, 502}, Handle: v2Adapt(s.apiDoctor)},
		asJob(v2Op(s, "plan", ActPlan, tagOps, "Run strand plan", "Starts `strand plan` as a job: what a seed or start would do.", false, job, none)),
		asJob(v2Op(s, "export", ActExport, tagOps, "Export the pipeline (config, state, schema)",
			"Starts `strand export` as a job; download the result with GET /jobs/{id}/download.", true, job,
			func(_ *http.Request, req v2ExportRequest) (string, map[string]string, error) {
				args := map[string]string{}
				v2Opt(args, "out", req.Out)
				return "", args, nil
			})),

		asJob(v2Op(s, "schema/diff", ActSchemaDiff, tagSchema, "Show source/target schema differences",
			"Starts `strand schema diff` as a job.", true, job,
			func(_ *http.Request, req v2SchemaDiffRequest) (string, map[string]string, error) {
				args := map[string]string{}
				v2Opt(args, "all", v2Bool(req.All))
				return "", args, nil
			})),
		asJob(v2Op(s, "schema/changes/{id}/approve", ActSchemaApprove, tagSchema, "Approve a pending schema change",
			"Applies the DDL of pending change `id` to the target (job). With `dry_run` only shows it.", true, job,
			func(r *http.Request, req v2SchemaApproveRequest) (string, map[string]string, error) {
				args := map[string]string{"id": r.PathValue("id")}
				if req.DryRun {
					return ActSchemaApproveDry, args, nil
				}
				args["confirm_name"] = req.Confirm
				return "", args, nil
			})),
		asJob(v2Op(s, "schema/init/dry-run", ActSchemaInitDry, tagSchema, "Show the target schema strand would create",
			"Starts `strand schema init --dry-run` as a job.", false, job, none)),
		asJob(v2Op(s, "objects/list", ActObjectsList, tagSchema, "List routines, views, triggers, events and users of the source",
			"Starts `strand objects list` as a job (MySQL/MariaDB source).", false, job, none)),
		asJob(v2Op(s, "objects/apply", ActObjectsApply, tagSchema, "Create source objects on the target",
			"Starts `strand objects apply --phase` as a job (MySQL/MariaDB source and MySQL target).", true, job,
			func(_ *http.Request, req v2ObjectsApplyRequest) (string, map[string]string, error) {
				return "", map[string]string{"phase": req.Phase, "confirm_name": req.Confirm}, nil
			})),

		wizard("repair", tagRepair, "State of the repair workflow", "Step, job, options and the actions allowed now (`can`)."),
		v2Op(s, "repair/begin", ActRepairBegin, tagRepair, "Begin a repair",
			"Waits until lag is under `lag_threshold`, then the next step is stop.", true, []int{409},
			func(_ *http.Request, req v2RepairBeginRequest) (string, map[string]string, error) {
				args := map[string]string{"confirm_name": req.Confirm}
				v2Opt(args, "lag_threshold", v2Float(req.LagThreshold))
				v2Opt(args, "table", req.Table)
				return "", args, nil
			}),
		v2Op(s, "repair/stop", ActRepairStop, tagRepair, "Stop the pipeline for the repair", "", false, []int{409, 502}, none),
		asJob(v2Op(s, "repair/run", ActRepairRun, tagRepair, "Run strand repair", "Starts `strand repair` as a job.", true, job,
			func(_ *http.Request, req v2ConfirmOnly) (string, map[string]string, error) {
				return "", map[string]string{"confirm_name": req.Confirm}, nil
			})),
		v2Op(s, "repair/start", ActRepairStart, tagRepair, "Start the pipeline after the repair", "", false, []int{409, 502}, none),
		v2Op(s, "repair/abort", ActRepairAbort, tagRepair, "Close the repair workflow",
			"Nothing is undone: a pipeline stopped by the workflow stays stopped.", false, []int{409}, none),

		wizard("promote", tagPromote, "State of the promote workflow", "Step, job, promote progress, rollback report and the actions allowed now (`can`)."),
		asJob(v2Op(s, "promote/plan", ActPromotePlan, tagPromote, "Plan the promote (dry run)",
			"Runs `strand promote --dry-run` as a job. Required before run.", true, job,
			func(_ *http.Request, req v2PromoteRequest) (string, map[string]string, error) {
				req.Confirm, req.ConfirmAgain = "", ""
				return "", promoteArgs(req), nil
			})),
		asJob(v2Op(s, "promote/run", ActPromoteRun, tagPromote, "Promote the target",
			"Fences the source, catches up, syncs sequences and opens writes on the target (job). Exit 10 needs a decision: see the workflow state.", true, job,
			func(_ *http.Request, req v2PromoteRequest) (string, map[string]string, error) {
				req.ConfirmAgain = ""
				return "", promoteArgs(req), nil
			})),
		asJob(v2Op(s, "promote/failover", ActPromoteFailover, tagPromote, "Promote with the source unreachable",
			"Only after a promote stopped for a decision. Writes not yet applied are lost; type the name twice.", true, job,
			func(_ *http.Request, req v2PromoteRequest) (string, map[string]string, error) {
				return "", promoteArgs(req), nil
			})),
		v2Op(s, "promote/abort", ActPromoteAbort, tagPromote, "Close the promote workflow",
			"Promote progress stays in `_strand_promote`; the next run resumes it.", false, []int{409}, none),
		asJob(v2Op(s, "promote/rollback", ActPromoteRollback, tagPromote, "Roll back a promote",
			"Holds the target read-only, lifts the source fence and lets the pipeline continue. Refused (job exit 10, tables listed in the workflow state) when the target took writes since the promote; `force` (name typed twice) accepts that those writes stay on the target only.", true, job,
			func(_ *http.Request, req v2RollbackRequest) (string, map[string]string, error) {
				args := map[string]string{}
				v2Opt(args, "target_dsn", req.TargetDSN)
				v2Opt(args, "fence_dsn", req.FenceDSN)
				v2Opt(args, "target_user", req.TargetUser)
				v2Opt(args, "target_password", req.TargetPassword)
				v2Opt(args, "fence_user", req.FenceUser)
				v2Opt(args, "fence_password", req.FencePassword)
				v2Opt(args, "app_role", req.AppRole)
				v2Opt(args, "schemas", req.Schemas)
				v2Opt(args, "source_app_roles", req.SourceAppRoles)
				args["confirm_name"] = req.Confirm
				if req.Force {
					args["confirm_name2"] = req.ConfirmAgain
					return ActPromoteRollbackForce, args, nil
				}
				return "", args, nil
			})),
	}
}
