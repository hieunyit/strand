package web

import (
	"net/http"

	"strand/internal/backup"
)

// backupRunDetailBody is the run log page.
type backupRunDetailBody struct {
	Run             backup.Run
	JobName         string
	RemediationHint string
	Running         bool
}

// pageBackupRunDetail shows one run of a backup job with its step-by-step log (refreshed while running).
func (s *Server) pageBackupRunDetail(w http.ResponseWriter, r *http.Request, sess *Session) {
	if s.db == nil || s.db.st == nil {
		http.Error(w, "backup metadata database unavailable", http.StatusServiceUnavailable)
		return
	}
	run, found, err := s.db.st.GetBackupRun(r.Context(), r.PathValue("id"))
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if !found {
		http.NotFound(w, r)
		return
	}
	body := backupRunDetailBody{Run: run, RemediationHint: run.Remediation(), Running: run.Status == string(backup.RunStatusRunning)}
	if j, ok, err := s.db.st.GetBackupJob(r.Context(), run.JobID); err == nil && ok {
		body.JobName = j.Name
	}
	refresh := 0
	if body.Running {
		refresh = 5
	}
	s.render(w, "backups_run_detail", sess, pageData{Title: "Run " + run.ID, Active: "backups-jobs", Refresh: refresh, Body: body})
}

// apiBackupRunGet returns one run with its log.
func (s *Server) apiBackupRunGet(w http.ResponseWriter, r *http.Request, _ *Session) {
	if s.db == nil || s.db.st == nil {
		writeErr(w, http.StatusServiceUnavailable, "backup metadata database unavailable")
		return
	}
	run, found, err := s.db.st.GetBackupRun(r.Context(), r.PathValue("id"))
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	if !found {
		writeErr(w, http.StatusNotFound, "backup run not found")
		return
	}
	writeJSON(w, http.StatusOK, struct {
		backup.Run
		RemediationHint string `json:"remediation_hint,omitempty"`
	}{run, run.Remediation()})
}
