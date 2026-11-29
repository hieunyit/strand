package web

import (
	"context"
	"testing"

	"strand/internal/backup"
)

// Converting a legacy job's inline connection to a saved one dropped its TLS settings: the job then took
// the saved connection's (empty) TLS mode and connected without TLS. A job with TLS must also not reuse
// a saved connection that has none.
func TestConvertConnectionKeepsTLS(t *testing.T) {
	e := newCPEnv(t)
	a := e.admin()
	seedLegacyJob(t, e, "legacy-plain", "db.legacy")
	a.must("POST", "/api/v1/backup-jobs/legacy-plain/convert-connection", nil, 200)
	j := backup.Job{ID: "legacy-tls", Name: "legacy-tls", EverySeconds: 3600, Bucket: "central-backups",
		JobOptions: backup.JobOptions{Method: backup.MethodMySQLDump, Source: "legacy-src",
			Conn: backup.ConnSpec{Host: "db.legacy", Port: 3306, User: "backup", PasswordEnv: "LEGACY_DB_PW", Databases: []string{"shop"}, TLSMode: "require"}}}
	if err := e.st.CreateBackupJob(context.Background(), j); err != nil {
		t.Fatal(err)
	}
	res := decode(t, a.must("POST", "/api/v1/backup-jobs/legacy-tls/convert-connection", nil, 200))
	if res["reused"] != false {
		t.Fatalf("a TLS job reused a connection without TLS: %v", res)
	}
	got, _, _ := e.st.GetBackupJob(context.Background(), "legacy-tls")
	if got.Conn.TLSMode != "require" {
		t.Fatalf("job TLS mode after convert = %q, want require", got.Conn.TLSMode)
	}
}
