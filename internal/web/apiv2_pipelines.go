package web

import (
	"net/http"
	"slices"
)

// Pipeline resources of /api/v2 (phase 1: registry, config, credentials, tuning, state, lifecycle, jobs).

// v2PipelineDetail is the body of GET /pipelines/{name}.
type v2PipelineDetail struct {
	Pipeline PipelineView `json:"pipeline"`
	Status   StatusView   `json:"status"`
}

// v2StartRequest is the body of POST /pipelines/{name}/start and /restart.
type v2StartRequest struct {
	// StartAt: start position for a pipeline without a checkpoint (GTID set, binlog file:pos, PG LSN, or "seed").
	// Background mode only.
	StartAt string `json:"start_at,omitempty"`
}

// v2PauseRequest is the body of POST /pipelines/{name}/pause and /resume.
type v2PauseRequest struct {
	// Scope: "all" (default) pauses or resumes replication and the snapshot; "snapshot" only the snapshot copy.
	Scope string `json:"scope,omitempty"`
}

// v2Confirm is the body of destructive operations.
type v2Confirm struct {
	// Confirm must repeat the pipeline name.
	Confirm string `json:"confirm"`
}

func (s *Server) v2PipelineRoutes() []v2Route {
	lifecycle := func(path, act, summary, desc string, body any) v2Route {
		perm, ok := ActionPermissions[act]
		if !ok {
			perm = PermAdmin
		}
		return v2Route{Method: "POST", Path: "/pipelines/{name}/" + path, Perm: perm, Tag: "Pipeline lifecycle", Summary: summary, Description: desc,
			Request: body, Response: ActionResult{}, Errors: []int{400, 404, 409, 502},
			Handle: func(w http.ResponseWriter, r *http.Request, sess *Session) {
				p := s.v2Pipeline(w, r)
				if p == nil {
					return
				}
				args := map[string]string{}
				if body != nil {
					var req v2StartRequest
					if !v2Decode(w, r, &req, true) {
						return
					}
					if req.StartAt != "" {
						args["start_at"] = req.StartAt
					}
				}
				s.v2RunAction(w, r, sess, p, act, args)
			}}
	}
	pause := func(path string, all, snapshot string, summary string) v2Route {
		return v2Route{Method: "POST", Path: "/pipelines/{name}/" + path, Perm: PermOperator, Tag: "Pipeline lifecycle", Summary: summary,
			Description: "`scope`: `all` (default) or `snapshot` (only the snapshot copy; CDC keeps applying).",
			Request:     v2PauseRequest{}, Response: ActionResult{}, Errors: []int{400, 404, 409, 502},
			Handle: func(w http.ResponseWriter, r *http.Request, sess *Session) {
				p := s.v2Pipeline(w, r)
				if p == nil {
					return
				}
				var req v2PauseRequest
				if !v2Decode(w, r, &req, true) {
					return
				}
				act := all
				switch req.Scope {
				case "", "all":
				case "snapshot":
					act = snapshot
				default:
					v2Err(w, http.StatusBadRequest, "invalid_request", "scope must be all or snapshot")
					return
				}
				s.v2RunAction(w, r, sess, p, act, nil)
			}}
	}
	tab := func(name, summary, desc string) v2Route {
		return v2Route{Method: "GET", Path: "/pipelines/{name}/" + name, Perm: PermRead, Tag: "Pipeline state", Summary: summary, Description: desc,
			Response: map[string]any{}, Errors: []int{404},
			Handle: v2Adapt(func(w http.ResponseWriter, r *http.Request, _ *Session) { s.apiPipelineTab(w, r, name) })}
	}
	return []v2Route{
		{Method: "GET", Path: "/pipelines", Perm: PermRead, Tag: "Pipelines", Summary: "List pipelines",
			Response: v2Page[PipelineView]{}, Query: append(v2PageParams(), v2Param{Name: "tag", Type: "string", Description: "only pipelines with this tag"}),
			Handle: s.v2Pipelines},
		{Method: "POST", Path: "/pipelines", Perm: PermAdmin, Tag: "Pipelines", Summary: "Create a pipeline",
			Description: "Same fields as the New pipeline wizard. Credentials are stored encrypted in the metadata database; the config file is written, then `validate` and `plan` run.",
			Request:     NewPipelineOpts{}, Response: map[string]any{}, Status: http.StatusCreated, Errors: []int{400, 409, 422},
			Handle: v2Adapt(s.apiPipelineCreate)},
		{Method: "GET", Path: "/pipelines/{name}", Perm: PermRead, Tag: "Pipelines", Summary: "Get a pipeline and its live status",
			Response: v2PipelineDetail{}, Errors: []int{404}, Handle: s.v2PipelineGet},
		{Method: "DELETE", Path: "/pipelines/{name}", Perm: PermAdmin, Tag: "Pipelines", Summary: "Delete a pipeline",
			Description: "Stops the pipeline first and refuses (409) unless it is proven stopped. Removes its config, state and registry entry; the target data stays.",
			Request:     v2Confirm{}, Response: ActionResult{}, Errors: []int{400, 404, 409}, Handle: s.v2PipelineDelete},

		{Method: "GET", Path: "/pipelines/{name}/config", Perm: PermAdmin, Tag: "Pipeline config", Summary: "Download the pipeline config (YAML)",
			RawResponse: "application/yaml", Errors: []int{404}, Handle: v2Adapt(s.apiConfigDownload)},
		{Method: "PUT", Path: "/pipelines/{name}/config", Perm: PermAdmin, Tag: "Pipeline config", Summary: "Replace the pipeline config",
			Description: "Validates the YAML, saves it (with a backup) and restarts the pipeline when `restart` is true.",
			Request:     configEditReq{}, Response: map[string]any{}, Errors: []int{400, 404, 409, 502, 503}, Handle: v2Adapt(s.apiConfigSave)},
		{Method: "POST", Path: "/pipelines/{name}/config/validate", Perm: PermAdmin, Tag: "Pipeline config", Summary: "Validate a config without saving it",
			Request: configEditReq{}, Response: map[string]any{}, Errors: []int{400, 404}, Handle: v2Adapt(s.apiConfigValidate)},
		{Method: "GET", Path: "/pipelines/{name}/credentials", Perm: PermAdmin, Tag: "Pipeline config", Summary: "List the pipeline credentials (values masked)",
			Response: map[string]any{}, Errors: []int{404}, Handle: v2Adapt(s.apiEnvGet)},
		{Method: "PUT", Path: "/pipelines/{name}/credentials", Perm: PermAdmin, Tag: "Pipeline config", Summary: "Update pipeline credentials",
			Description: "`entries`: variable name → value. Values are stored encrypted and never returned.",
			Request:     envSaveReq{}, Response: map[string]any{}, Errors: []int{400, 404, 409, 503}, Handle: v2Adapt(s.apiEnvSave)},
		{Method: "GET", Path: "/pipelines/{name}/tuning", Perm: PermRead, Tag: "Pipeline config", Summary: "Get the tunable settings",
			Response: map[string]any{}, Errors: []int{404}, Handle: v2Adapt(s.apiTuningGet)},
		{Method: "PUT", Path: "/pipelines/{name}/tuning", Perm: PermAdmin, Tag: "Pipeline config", Summary: "Change tunable settings",
			Request: map[string]any{}, Response: map[string]any{}, Errors: []int{400, 404, 409}, Handle: v2Adapt(s.apiTuningSave)},

		tab("status", "Live status (as strand top)", "Lag, throughput, governor zone, snapshot progress and ETA, from the pipeline's admin socket."),
		tab("tables", "Tables of the pipeline", "Per table: state, rows, row key, scope (config or added)."),
		tab("checkpoint", "Checkpoint", "Applied position and its age."),
		tab("errors", "Recent errors", ""),
		tab("logs", "Recent log lines", ""),
		tab("series", "Metric history", "Lag, throughput, holes, spool: samples of the last hours."),
		{Method: "GET", Path: "/pipelines/{name}/tables/{table}", Perm: PermRead, Tag: "Pipeline state", Summary: "One table of the pipeline",
			Response: map[string]any{}, Errors: []int{404}, Handle: v2Adapt(s.apiTableDetail)},
		{Method: "GET", Path: "/pipelines/{name}/source-tables", Perm: PermRead, Tag: "Pipeline state", Summary: "Source tables and whether each is in the pipeline",
			Response: SourceTablesView{}, Errors: []int{404}, Handle: v2Adapt(s.apiSourceTables)},
		{Method: "GET", Path: "/pipelines/{name}/jobs", Perm: PermRead, Tag: "Jobs", Summary: "Jobs of a pipeline",
			Response: v2Page[JobStatus]{}, Query: v2PageParams(), Errors: []int{404}, Handle: s.v2PipelineJobs},

		lifecycle("start", ActStart, "Start the pipeline", "Background or systemd mode, as the Start button.", v2StartRequest{}),
		lifecycle("stop", ActStop, "Stop the pipeline", "Graceful stop: the checkpoint is written before the process exits.", nil),
		lifecycle("restart", ActRestart, "Restart the pipeline", "", v2StartRequest{}),
		lifecycle("enable", ActEnable, "Enable start at boot (systemd mode)", "", nil),
		lifecycle("disable", ActDisable, "Disable start at boot (systemd mode)", "", nil),
		pause("pause", ActPause, ActPauseSnapshot, "Pause the pipeline"),
		pause("resume", ActResume, ActResumeSnapOnly, "Resume the pipeline"),
	}
}

func (s *Server) v2Pipelines(w http.ResponseWriter, r *http.Request, _ *Session) {
	tag := r.URL.Query().Get("tag")
	views := make([]PipelineView, 0)
	for _, p := range s.reg.List() {
		v := s.view(p)
		if tag != "" && !slices.Contains(v.Tags, tag) {
			continue
		}
		views = append(views, v)
	}
	if page, ok := v2Paginate(w, r, views); ok {
		v2Write(w, http.StatusOK, page)
	}
}

func (s *Server) v2PipelineGet(w http.ResponseWriter, r *http.Request, _ *Session) {
	if p := s.v2Pipeline(w, r); p != nil {
		v2Write(w, http.StatusOK, v2PipelineDetail{Pipeline: s.view(p), Status: s.statusView(r.Context(), p)})
	}
}

func (s *Server) v2PipelineDelete(w http.ResponseWriter, r *http.Request, sess *Session) {
	p := s.v2Pipeline(w, r)
	if p == nil {
		return
	}
	var req v2Confirm
	if !v2Decode(w, r, &req, false) {
		return
	}
	if req.Confirm != p.Name {
		v2Err(w, http.StatusBadRequest, "confirmation_required", "confirm must repeat the pipeline name")
		return
	}
	s.v2RunAction(w, r, sess, p, ActDelete, map[string]string{"confirm_name": p.Name})
}

func (s *Server) v2PipelineJobs(w http.ResponseWriter, r *http.Request, _ *Session) {
	if p := s.v2Pipeline(w, r); p != nil {
		if page, ok := v2Paginate(w, r, s.listJobs(p.Name)); ok {
			v2Write(w, http.StatusOK, page)
		}
	}
}
