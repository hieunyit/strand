package web

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/url"
	"strings"

	"strand/internal/backup"
)

// /api/v2 phase 3: backups, users, account, settings, tunnels, archive and tools. These routes run the
// /api/v1 handlers (same checks, audit and stored data) under v2 paths, errors and list envelopes. The
// permission of each route is the one the RBAC rules give its /api/v1 twin, so the two cannot disagree.

// v1Perm is the permission RequiredPermissionForRequest gives "METHOD /api/v1/path" ({x} segments filled).
func v1Perm(route string) Permission {
	method, path, _ := strings.Cut(route, " ")
	path = pathParamRE.ReplaceAllString(path, "x")
	return RequiredPermissionForRequest(&http.Request{Method: method, URL: &url.URL{Path: path}})
}

// v2V1 declares a v2 route served by a v1 handler; v1 names the twin route whose permission applies.
func v2V1(method, path, v1, tag, summary string, h authedHandler) v2Route {
	return v2Route{Method: method, Path: path, Perm: v1Perm(v1), Tag: tag, Summary: summary,
		Response: map[string]any{}, Errors: []int{400, 404, 409, 503}, Handle: v2Adapt(h)}
}

func (rt v2Route) body(req any) v2Route { rt.Request = req; return rt }
func (rt v2Route) status(st int) v2Route {
	rt.Status = st
	return rt
}
func (rt v2Route) created() v2Route               { rt.Status = http.StatusCreated; return rt }
func (rt v2Route) describe(d string) v2Route      { rt.Description = d; return rt }
func (rt v2Route) raw(contentType string) v2Route { rt.RawResponse = contentType; return rt }

// list serves the v1 list under the v2 envelope: the array at key becomes "items"; the other fields of the
// v1 body stay (for example the notification events). paginate: cut with ?limit/?cursor here; otherwise the
// v1 handler pages itself and its next_cursor is kept.
func (rt v2Route) list(h authedHandler, key string, paginate bool) v2Route {
	rt.Handle = v2AdaptList(h, key, paginate)
	if paginate {
		rt.Query = append(rt.Query, v2PageParams()...)
	}
	rt.Description = strings.TrimSpace(rt.Description + "\n\nThe list is in `items`.")
	return rt
}

// v2Buffer records a handler response.
type v2Buffer struct {
	header http.Header
	status int
	body   bytes.Buffer
}

func (b *v2Buffer) Header() http.Header         { return b.header }
func (b *v2Buffer) Write(p []byte) (int, error) { return b.body.Write(p) }
func (b *v2Buffer) WriteHeader(status int) {
	if b.status == 0 {
		b.status = status
	}
}

func v2AdaptList(h authedHandler, key string, paginate bool) authedHandler {
	return func(w http.ResponseWriter, r *http.Request, sess *Session) {
		rec := &v2Buffer{header: http.Header{}}
		h(rec, r, sess)
		if rec.status == 0 {
			rec.status = http.StatusOK
		}
		var obj map[string]json.RawMessage
		if rec.status != http.StatusOK || json.Unmarshal(rec.body.Bytes(), &obj) != nil {
			for k, v := range rec.header {
				w.Header()[k] = v
			}
			aw := &v2ErrRewriter{ResponseWriter: w}
			aw.WriteHeader(rec.status)
			_, _ = aw.Write(rec.body.Bytes())
			aw.finish()
			return
		}
		var items []json.RawMessage
		if raw, ok := obj[key]; ok {
			_ = json.Unmarshal(raw, &items)
		}
		if items == nil {
			items = []json.RawMessage{}
		}
		out := make(map[string]any, len(obj)+1)
		for k, v := range obj {
			if k != key {
				out[k] = v
			}
		}
		out["items"] = items
		if paginate {
			page, ok := v2Paginate(w, r, items)
			if !ok {
				return
			}
			out["items"] = page.Items
			if page.NextCursor != "" {
				out["next_cursor"] = page.NextCursor
			}
		}
		v2Write(w, http.StatusOK, out)
	}
}

func (s *Server) v2AdminRoutes() []v2Route {
	const (
		tUsers    = "Users"
		tAccount  = "Account"
		tSettings = "Settings"
		tTools    = "Tools"
	)
	r := v2V1
	return []v2Route{
		r("GET", "/users", "GET /api/v1/users", tUsers, "List users", nil).list(s.apiUsersList, "users", true),
		r("POST", "/users", "POST /api/v1/users", tUsers, "Create a user", s.apiUserCreate).body(userCreateRequest{}).created().
			describe("An empty password generates one, returned once."),
		r("GET", "/users/{username}", "GET /api/v1/users/{username}", tUsers, "Get a user", s.apiUserGet),
		r("PUT", "/users/{username}/role", "POST /api/v1/users/{username}/role", tUsers, "Change the role of a user", s.apiUserSetRole).
			body(userRoleRequest{}).describe("The last enabled admin cannot be demoted."),
		r("POST", "/users/{username}/disable", "POST /api/v1/users/{username}/disable", tUsers, "Disable a user", s.apiUserDisable).
			describe("Ends the user's sessions and revokes their API tokens. The last enabled admin cannot be disabled."),
		r("POST", "/users/{username}/enable", "POST /api/v1/users/{username}/enable", tUsers, "Enable a user", s.apiUserEnable),
		r("POST", "/users/{username}/reset-password", "POST /api/v1/users/{username}/reset-password", tUsers, "Reset the password of a user", s.apiUserResetPassword).
			body(userPasswordRequest{}),
		r("DELETE", "/users/{username}/tokens", "POST /api/v1/users/{username}/tokens/revoke", tUsers, "Revoke every API token of a user", s.apiUserRevokeTokens),
		r("DELETE", "/users/{username}", "DELETE /api/v1/users/{username}", tUsers, "Delete a user", s.apiUserDelete),

		r("GET", "/account", "GET /api/v1/account", tAccount, "My account", s.apiAccountGet),
		r("POST", "/account/password", "POST /api/v1/account/password", tAccount, "Change my password", s.apiAccountChangePassword).
			body(accountPasswordRequest{}).describe("Other sessions of the account are signed out."),
		r("GET", "/account/sessions", "GET /api/v1/account/sessions", tAccount, "My sessions", nil).list(s.apiAccountSessionsList, "sessions", true),
		r("POST", "/account/sessions/signout-others", "POST /api/v1/account/sessions/signout-others", tAccount, "Sign out my other sessions", s.apiAccountSignoutOthers),

		r("GET", "/settings", "GET /api/v1/settings", tSettings, "Server settings", s.apiSettingsGet),
		r("PUT", "/settings", "POST /api/v1/settings", tSettings, "Change server settings", s.apiSettingsSave).
			body(map[string]any{}).describe("A JSON object of setting key to value, as returned by GET /settings: only the keys sent change; null resets a key."),
		r("GET", "/overview", "GET /api/v1/overview", tSettings, "Overview of every pipeline and job", s.apiOverview),
		r("GET", "/config/schema", "GET /api/v1/config/schema", tSettings, "JSON Schema of the pipeline config", s.apiConfigSchema),

		{Method: "GET", Path: "/tunnels", Perm: v1Perm("GET /tunnels"), Tag: tTools, Summary: "Open SSH tunnels",
			Response: v2Page[tunnelItem]{}, Handle: func(w http.ResponseWriter, _ *http.Request, _ *Session) {
				v2Write(w, http.StatusOK, v2Page[tunnelItem]{Items: s.activeTunnels()})
			}},
		r("POST", "/tunnels", "POST /api/v1/tunnels", tTools, "Open an SSH tunnel", s.apiTunnelOpen).body(tunnelOpenRequest{}),
		r("DELETE", "/tunnels/{id}", "POST /api/v1/tunnels/{id}/stop", tTools, "Close an SSH tunnel", s.apiTunnelStop),
		r("POST", "/archive/start", "POST /api/v1/archive/start", tTools, "Start archiving the CDC stream of a pipeline", s.apiArchiveStart).status(202).
			body(archiveStartRequest{}),
		r("POST", "/archive/stop", "POST /api/v1/archive/stop", tTools, "Stop an archive job", s.apiArchiveStop).body(archiveStopRequest{}),
		r("POST", "/tools/spool-inspect", "POST /api/v1/tools/spool-inspect", tTools, "Inspect the spool of a pipeline", s.apiSpoolInspect).
			body(spoolInspectRequest{}),
		r("POST", "/connections/test", "POST /api/v1/pipeline-connections/test", tTools, "Test a source or target connection", s.apiPipelineConnTest).
			body(map[string]any{}).describe("Same fields as the connection step of POST /pipelines; nothing is saved."),
		r("POST", "/source/databases", "POST /api/v1/source/databases", tTools, "List the databases of a source", s.apiSourceDatabases).
			body(map[string]any{}),
	}
}

func (s *Server) v2BackupRoutes() []v2Route {
	const (
		tJobs = "Backup jobs"
		tRPs  = "Restore points"
		tConn = "Backup connections"
		tRepo = "Backup repositories"
		tPol  = "Backup policies"
		tNote = "Backup notifications"
		tRep  = "Backup reports"
	)
	r := v2V1
	return []v2Route{
		r("GET", "/backup-jobs", "GET /api/v1/backup-jobs", tJobs, "List backup jobs", nil).list(s.apiBackupJobs, "jobs", true),
		r("POST", "/backup-jobs", "POST /api/v1/backup-jobs", tJobs, "Create a backup job", s.apiBackupJobCreate).body(backupJobRequest{}).created(),
		r("GET", "/backup-jobs/{id}", "GET /api/v1/backup-jobs/{id}", tJobs, "Get a backup job", s.apiBackupJobGet),
		r("PUT", "/backup-jobs/{id}", "PUT /api/v1/backup-jobs/{id}", tJobs, "Replace a backup job", s.apiBackupJobUpdate).body(backupJobRequest{}),
		r("DELETE", "/backup-jobs/{id}", "DELETE /api/v1/backup-jobs/{id}", tJobs, "Delete a backup job", s.apiBackupJobDelete).status(204),
		r("GET", "/backup-jobs/{id}/runs", "GET /api/v1/backup-jobs/{id}/runs", tJobs, "Runs of a backup job", s.apiBackupJobRuns),
		r("POST", "/backup-jobs/{id}/start", "POST /api/v1/backup-jobs/{id}/start", tJobs, "Enable the schedule of a backup job", s.apiBackupJobStart),
		r("POST", "/backup-jobs/{id}/stop", "POST /api/v1/backup-jobs/{id}/stop", tJobs, "Disable the schedule of a backup job", s.apiBackupJobStop),
		r("POST", "/backup-jobs/{id}/run", "POST /api/v1/backup-jobs/{id}/run", tJobs, "Run a backup job now", s.apiBackupJobRun).status(202),
		r("POST", "/backup-jobs/{id}/verify", "POST /api/v1/backup-jobs/{id}/verify", tJobs, "Verify the restore points of a backup job", s.apiBackupJobOp("verify")).status(202),
		r("POST", "/backup-jobs/{id}/prune", "POST /api/v1/backup-jobs/{id}/prune", tJobs, "Apply the retention of a backup job now", s.apiBackupJobOp("prune")).status(202),
		r("POST", "/backup-jobs/{id}/retention-preview", "POST /api/v1/backup-jobs/{id}/retention-preview", tJobs, "Preview what retention would delete", s.apiBackupRetentionPreview).
			body(backup.RetentionPolicy{}).describe("Optional body: an edited retention policy to preview instead of the saved one."),
		r("POST", "/backup-jobs/{id}/convert-connection", "POST /api/v1/backup-jobs/{id}/convert-connection", tJobs, "Save the inline connection of a job as a backup connection", s.apiBackupJobConvertConnection).
			body(convertConnectionRequest{}),
		r("GET", "/backup-runs/{id}", "GET /api/v1/backup-runs/{id}", tJobs, "Get a backup run with its step-by-step log", s.apiBackupRunGet),
		r("POST", "/backup-runs/{id}/cancel", "POST /api/v1/backup-runs/{id}/cancel", tJobs, "Cancel a running backup", s.apiBackupRunCancel),

		r("GET", "/backups", "GET /api/v1/backups", tRPs, "List restore points", nil).list(s.apiBackups, "backups", false).
			describe("Filters and paging as the console catalog (`limit`, `cursor`, `job`, `status`...)."),
		r("GET", "/backups/summary", "GET /api/v1/backups/summary", tRPs, "Restore point totals", s.apiBackupSummary),
		r("GET", "/backups/{id}", "GET /api/v1/backups/{id}", tRPs, "Get a restore point", s.apiBackup),
		r("GET", "/backups/{id}/status", "GET /api/v1/backups/{id}/status", tRPs, "Status of a restore point", s.apiBackupStatus),
		r("GET", "/backups/{id}/checks", "GET /api/v1/backups/{id}/checks", tRPs, "Verification checks of a restore point", s.apiBackupChecks),
		r("GET", "/backups/{id}/manifest", "GET /api/v1/backups/{id}/manifest", tRPs, "Manifest of a restore point", s.apiBackupManifest),
		r("POST", "/backups/{id}/legal-hold", "POST /api/v1/backups/{id}/legal-hold", tRPs, "Set or clear a legal hold", s.apiBackupLegalHold).body(legalHoldRequest{}),
		r("POST", "/backups/{id}/verify", "POST /api/v1/backups/{id}/verify", tRPs, "Verify a restore point", s.apiBackupVerifyOne).status(202),
		r("POST", "/backups/{id}/copy", "POST /api/v1/backups/{id}/copy", tRPs, "Copy a restore point to another repository", s.apiBackupCopy).status(202).body(backupCopyRequest{}),
		r("DELETE", "/backups/{id}", "DELETE /api/v1/backups/{id}", tRPs, "Delete a restore point", s.apiBackupDelete).status(202).
			describe("Operators may delete only restore points that are not complete; legal hold and Object Lock still apply."),
		r("POST", "/backup-restores", "POST /api/v1/backup-restores", tRPs, "Restore a restore point", s.apiBackupRestore).status(202).body(RestoreRequest{}),

		r("GET", "/backup-connections", "GET /api/v1/backup-connections", tConn, "List backup connections", nil).list(s.apiConnList, "connections", true),
		r("POST", "/backup-connections", "POST /api/v1/backup-connections", tConn, "Create a backup connection", s.apiConnSave(false)).body(connRequest{}).created(),
		r("POST", "/backup-connections/test", "POST /api/v1/backup-connections/test", tConn, "Test an unsaved backup connection", s.apiConnTest(false)).body(connRequest{}),
		r("GET", "/backup-connections/{id}", "GET /api/v1/backup-connections/{id}", tConn, "Get a backup connection", s.apiConnGet),
		r("PUT", "/backup-connections/{id}", "PUT /api/v1/backup-connections/{id}", tConn, "Replace a backup connection", s.apiConnSave(true)).body(connRequest{}),
		r("DELETE", "/backup-connections/{id}", "DELETE /api/v1/backup-connections/{id}", tConn, "Delete a backup connection", s.apiConnDelete).status(204),
		r("POST", "/backup-connections/{id}/test", "POST /api/v1/backup-connections/{id}/test", tConn, "Test a backup connection", s.apiConnTest(true)),

		r("GET", "/backup-repositories", "GET /api/v1/backup-repositories", tRepo, "List backup repositories", nil).list(s.apiBackupRepos, "repositories", true),
		r("POST", "/backup-repositories", "POST /api/v1/backup-repositories", tRepo, "Create a backup repository", s.apiBackupRepoSave(false)).body(repoRequest{}),
		r("POST", "/backup-repositories/test", "POST /api/v1/backup-repositories/test", tRepo, "Test an unsaved backup repository", s.apiBackupRepoTestDraft).body(repoRequest{}),
		r("GET", "/backup-repositories/{id}", "GET /api/v1/backup-repositories/{id}", tRepo, "Get a backup repository", s.apiBackupRepoGet),
		r("PUT", "/backup-repositories/{id}", "PUT /api/v1/backup-repositories/{id}", tRepo, "Replace a backup repository", s.apiBackupRepoSave(true)).body(repoRequest{}),
		r("DELETE", "/backup-repositories/{id}", "DELETE /api/v1/backup-repositories/{id}", tRepo, "Delete a backup repository", s.apiBackupRepoDelete).status(204),
		r("POST", "/backup-repositories/{id}/test", "POST /api/v1/backup-repositories/{id}/test", tRepo, "Test a backup repository", s.apiBackupRepoTest),

		r("GET", "/backup-policies", "GET /api/v1/backup-policies", tPol, "List backup policies", nil).list(s.apiPolicyList, "policies", true),
		r("POST", "/backup-policies", "POST /api/v1/backup-policies", tPol, "Create a backup policy", s.apiPolicySave(false)).body(backup.Policy{}).created(),
		r("GET", "/backup-policies/{id}", "GET /api/v1/backup-policies/{id}", tPol, "Get a backup policy", s.apiPolicyGet),
		r("PUT", "/backup-policies/{id}", "PUT /api/v1/backup-policies/{id}", tPol, "Replace a backup policy", s.apiPolicySave(true)).body(backup.Policy{}),
		r("DELETE", "/backup-policies/{id}", "DELETE /api/v1/backup-policies/{id}", tPol, "Delete a backup policy", s.apiPolicyDelete).status(204),
		r("POST", "/backup-policies/{id}/preview", "POST /api/v1/backup-policies/{id}/preview", tPol, "Preview the effect of a policy on its jobs", s.apiPolicyPreview),
		r("POST", "/backup-schedules/preview", "POST /api/v1/backup-schedules/preview", tPol, "List the next run times of a schedule", s.apiSchedulePreview).body(schedulePreviewRequest{}),

		r("GET", "/backup-notify-channels", "GET /api/v1/backup-notify-channels", tNote, "List notification channels", nil).list(s.apiChannelList, "channels", true),
		r("POST", "/backup-notify-channels", "POST /api/v1/backup-notify-channels", tNote, "Create a notification channel", s.apiChannelSave(false)).body(channelRequest{}).created(),
		r("GET", "/backup-notify-channels/{id}", "GET /api/v1/backup-notify-channels/{id}", tNote, "Get a notification channel", s.apiChannelGet),
		r("PUT", "/backup-notify-channels/{id}", "PUT /api/v1/backup-notify-channels/{id}", tNote, "Replace a notification channel", s.apiChannelSave(true)).body(channelRequest{}),
		r("DELETE", "/backup-notify-channels/{id}", "DELETE /api/v1/backup-notify-channels/{id}", tNote, "Delete a notification channel", s.apiChannelDelete).status(204),
		r("POST", "/backup-notify-channels/{id}/test", "POST /api/v1/backup-notify-channels/{id}/test", tNote, "Send a test notification", s.apiChannelTest),
		r("GET", "/backup-notify-rules", "GET /api/v1/backup-notify-rules", tNote, "List notification rules", nil).list(s.apiRuleList, "rules", true),
		r("POST", "/backup-notify-rules", "POST /api/v1/backup-notify-rules", tNote, "Create a notification rule", s.apiRuleCreate).body(ruleRequest{}).created(),
		r("PUT", "/backup-notify-rules/{id}", "PUT /api/v1/backup-notify-rules/{id}", tNote, "Enable or disable a notification rule", s.apiRuleUpdate).body(ruleUpdateRequest{}),
		r("DELETE", "/backup-notify-rules/{id}", "DELETE /api/v1/backup-notify-rules/{id}", tNote, "Delete a notification rule", s.apiRuleDelete).status(204),

		r("GET", "/backup-rpo", "GET /api/v1/backup-rpo", tRep, "Recovery point objective per source", s.apiBackupRPO),
		r("GET", "/backup-reports/compliance", "GET /api/v1/backup-reports/compliance", tRep, "Backup compliance report", s.apiBackupCompliance),
		r("GET", "/backup-reports/compliance.csv", "GET /api/v1/backup-reports/compliance.csv", tRep, "Backup compliance report (CSV)", s.apiBackupComplianceCSV).raw("text/csv"),
		r("GET", "/backup-activity", "GET /api/v1/backup-activity", tRep, "Backup activity feed", nil).list(s.apiBackupActivity, "activity", false),
		r("GET", "/backup-tools", "GET /api/v1/backup-tools", tRep, "Native backup tools on this host", s.apiBackupTools),
		r("GET", "/backup-keys", "GET /api/v1/backup-keys", tRep, "Backup encryption keys (ids and fingerprints)", s.apiBackupKeys),
	}
}
