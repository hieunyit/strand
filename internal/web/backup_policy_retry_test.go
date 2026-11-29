package web

import (
	"context"
	"testing"
)

// A policy edit that changed only the retry settings was skipped when refreshing the jobs that follow
// the policy: RetryMax and RetryBackoffSeconds live outside JobOptions, which was all that was compared.
func TestPolicyRetryEditReachesFollowingJobs(t *testing.T) {
	e := newCPEnv(t)
	a := e.admin()
	cid := connID(t, a.must("POST", "/api/v1/backup-connections", storedConn("prod"), 201))
	id := decode(t, a.must("POST", "/api/v1/backup-jobs", policyJobBody("retry-follow", cid, "policy-silver", nil), 201))["job"].(map[string]any)["id"].(string)
	silver := decode(t, a.must("GET", "/api/v1/backup-policies/policy-silver", nil, 200))["policy"].(map[string]any)
	silver["retry_max"] = 3
	silver["retry_backoff_seconds"] = 60
	a.must("PUT", "/api/v1/backup-policies/policy-silver", silver, 200)
	j, _, err := e.st.GetBackupJob(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	if j.RetryMax != 3 || j.RetryBackoffSeconds != 60 {
		t.Fatalf("job after a retry-only policy edit: retry_max=%d retry_backoff_seconds=%d, want 3 and 60", j.RetryMax, j.RetryBackoffSeconds)
	}
}
