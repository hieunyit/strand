package web

import (
	"net/http"
	"runtime"
	"strconv"
)

// v2JobView is one job with the verify outcome when the job is a verify.
type v2JobView struct {
	Job           JobStatus      `json:"job"`
	VerifyOutcome *verifyOutcome `json:"verify_outcome,omitempty"`
}

// v2Health is the body of GET /health.
type v2Health struct {
	Status   string `json:"status"` // ok | standby
	Role     string `json:"role"`   // active | standby (lease)
	Database bool   `json:"database"`
}

// v2Version is the body of GET /version.
type v2Version struct {
	Version   string `json:"version"` // strand version and commit, as `strand version`
	GoVersion string `json:"go_version"`
	API       string `json:"api"`
}

// v2Me is the body of GET /me.
type v2Me struct {
	Username string `json:"username"`
	Role     string `json:"role"`
	// Via: session (cookie) or token; TokenID is set for a token.
	Via     string `json:"via"`
	TokenID int64  `json:"token_id,omitempty"`
}

func (s *Server) v2MetaRoutes() []v2Route {
	return []v2Route{
		{Method: "GET", Path: "/health", Perm: PermRead, Tag: "System", Summary: "Health of this Strand Web instance",
			Response: v2Health{}, Handle: s.v2Health},
		{Method: "GET", Path: "/version", Perm: PermRead, Tag: "System", Summary: "Version of Strand", Response: v2Version{}, Handle: s.v2VersionInfo},
		{Method: "GET", Path: "/me", Perm: PermRead, Tag: "System", Summary: "Who is calling", Description: "The user and the effective role of the request (a token acts with at most its role).",
			Response: v2Me{}, Handle: s.v2WhoAmI},
		{Method: "GET", Path: "/openapi.json", Perm: PermRead, Tag: "System", Summary: "OpenAPI 3.1 document of this API",
			RawResponse: "application/json", Handle: s.v2OpenAPI},
	}
}

func (s *Server) v2JobRoutes() []v2Route {
	return []v2Route{
		{Method: "GET", Path: "/jobs", Perm: PermRead, Tag: "Jobs", Summary: "List jobs",
			Description: "Jobs started from the console or the API (verify, plan, doctor, export, promote, repair, seed...), newest first.",
			Response:    v2Page[JobStatus]{},
			Query: append(v2PageParams(),
				v2Param{Name: "pipeline", Type: "string", Description: "only the jobs of this pipeline"},
				v2Param{Name: "running", Type: "boolean", Description: "true: only running jobs; false: only finished ones"}),
			Errors: []int{400}, Handle: s.v2Jobs},
		{Method: "GET", Path: "/jobs/{id}", Perm: PermRead, Tag: "Jobs", Summary: "Get a job",
			Description: "`job.running` turns false when the job ends; `job.exit_code` is the exit code of the strand command (0 = success; see USAGE §8.3).",
			Response:    v2JobView{}, Errors: []int{404}, Handle: s.v2Job},
		{Method: "GET", Path: "/jobs/{id}/output", Perm: PermRead, Tag: "Jobs", Summary: "Read job output",
			Description: "Output from byte `offset`. Call again with the returned `offset` until `running` is false. Passwords and DSNs are masked.",
			Response:    JobOutput{}, Query: []v2Param{{Name: "offset", Type: "integer", Description: "byte offset (default 0)"}},
			Errors: []int{404}, Handle: s.v2JobOutput},
		{Method: "GET", Path: "/jobs/{id}/download", Perm: PermAdmin, Tag: "Jobs", Summary: "Download the artifact of an export job",
			RawResponse: "application/octet-stream", Errors: []int{400, 404, 409}, Handle: v2Adapt(s.apiJobDownload)},
		{Method: "DELETE", Path: "/jobs/{id}", Perm: PermOperator, Tag: "Jobs", Summary: "Cancel a running job",
			Response: ActionResult{}, Errors: []int{404, 409}, Handle: s.v2CancelJob},
	}
}

func (s *Server) v2Health(w http.ResponseWriter, _ *http.Request, _ *Session) {
	h := v2Health{Status: "ok", Role: RoleActive, Database: s.db != nil && s.db.st != nil}
	if !s.isActive() {
		h.Status, h.Role = "standby", RoleStandby
	}
	v2Write(w, http.StatusOK, h)
}

func (s *Server) v2VersionInfo(w http.ResponseWriter, _ *http.Request, _ *Session) {
	v2Write(w, http.StatusOK, v2Version{Version: s.version, GoVersion: runtime.Version(), API: "v2"})
}

func (s *Server) v2WhoAmI(w http.ResponseWriter, _ *http.Request, sess *Session) {
	me := v2Me{Username: sess.Username, Role: string(sess.Role), Via: "session"}
	if sess.TokenID != 0 || sess.CSRF == "" {
		me.Via, me.TokenID = "token", sess.TokenID
	}
	v2Write(w, http.StatusOK, me)
}

func (s *Server) v2Jobs(w http.ResponseWriter, r *http.Request, _ *Session) {
	pl := r.URL.Query().Get("pipeline")
	if pl != "" && !ValidName(pl) {
		v2Err(w, http.StatusBadRequest, "invalid_request", "invalid pipeline name")
		return
	}
	running := r.URL.Query().Get("running")
	if running != "" && running != "true" && running != "false" {
		v2Err(w, http.StatusBadRequest, "invalid_request", "running must be true or false")
		return
	}
	all := s.listJobs(pl)
	out := make([]JobStatus, 0, len(all))
	for _, j := range all {
		if (running == "true" && !j.Running) || (running == "false" && j.Running) {
			continue
		}
		out = append(out, j)
	}
	if page, ok := v2Paginate(w, r, out); ok {
		v2Write(w, http.StatusOK, page)
	}
}

func (s *Server) v2LookupJob(w http.ResponseWriter, r *http.Request) (JobStatus, bool) {
	id := r.PathValue("id")
	if s.jobRunner() != nil && JobIDRE.MatchString(id) {
		if j, ok := s.jobRunner().Get(id); ok {
			return j, true
		}
	}
	v2Err(w, http.StatusNotFound, "job_not_found", "job not found")
	return JobStatus{}, false
}

func (s *Server) v2Job(w http.ResponseWriter, r *http.Request, _ *Session) {
	if j, ok := s.v2LookupJob(w, r); ok {
		v2Write(w, http.StatusOK, v2JobView{Job: j, VerifyOutcome: s.jobVerifyOutcome(j)})
	}
}

func (s *Server) v2JobOutput(w http.ResponseWriter, r *http.Request, _ *Session) {
	j, ok := s.v2LookupJob(w, r)
	if !ok {
		return
	}
	var off int64
	if o := r.URL.Query().Get("offset"); o != "" {
		n, err := strconv.ParseInt(o, 10, 64)
		if err != nil || n < 0 {
			v2Err(w, http.StatusBadRequest, "invalid_request", "offset must be a non-negative integer")
			return
		}
		off = n
	}
	out, _ := s.jobRunner().Output(j.ID, off)
	v2Write(w, http.StatusOK, out)
}

func (s *Server) v2CancelJob(w http.ResponseWriter, r *http.Request, sess *Session) {
	j, ok := s.v2LookupJob(w, r)
	if !ok {
		return
	}
	if !j.Running {
		v2Err(w, http.StatusConflict, "job_finished", "the job has already finished")
		return
	}
	p := s.reg.Get(j.Pipeline)
	if p == nil {
		v2Err(w, http.StatusConflict, "pipeline_not_found", "the job's pipeline is no longer registered")
		return
	}
	res, err := s.runActionAudited(r, sess, p, ActJobCancel, map[string]string{"job_id": j.ID})
	if err != nil {
		v2ErrFrom(w, err, http.StatusBadGateway)
		return
	}
	v2Write(w, http.StatusOK, res)
}
