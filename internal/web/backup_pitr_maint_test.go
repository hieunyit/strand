package web

import (
	"context"
	"testing"

	"strand/internal/backup"
	"strand/internal/web/store"
)

// A job with log archiving whose PITR setup is invalid (pg_dump base) skipped all of its maintenance:
// the `continue` after the PITR check also skipped retention, verification and notifications.
func TestInvalidPITRStillRunsRetention(t *testing.T) {
	st := store.NewMem()
	job := backup.Job{ID: "bjob-pitr", Name: "pg", EverySeconds: 3600, Bucket: "central-backups", Enabled: true,
		JobOptions: backup.JobOptions{Method: backup.MethodPGDump, Source: "pg-prod", LogArchive: true,
			Conn:      backup.ConnSpec{Host: "db1", Databases: []string{"app"}},
			Retention: backup.RetentionPolicy{KeepDaily: 7}}}
	if backup.ValidatePITR(job) == nil {
		t.Fatal("test job must fail PITR validation")
	}
	e := dbEnv(t, st, nil, nil)
	waitIdle(t, e, "backup-prune-bjob-pitr")
	if err := st.CreateBackupJob(context.Background(), job); err != nil {
		t.Fatal(err)
	}
	e.srv.backupMaintenanceTick(context.Background())
	prunes := 0
	for _, p := range e.srv.jobRunner().List("backup-prune-" + job.ID) {
		if p.Kind == "backup-prune" {
			prunes++
		}
	}
	if prunes != 1 {
		t.Fatalf("retention started %d times for a job with invalid PITR, want 1", prunes)
	}
}
