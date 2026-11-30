package main

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"strand/internal/backup"
	"strand/internal/web/store"
)

// A run used to keep only its error message. Its step-by-step log is now stored with the run while it
// runs and when it ends (job, outcome, remediation hint), with the job's database password removed.
func TestTrackedRunStoresItsLog(t *testing.T) {
	st := store.NewMem()
	ctx := context.Background()
	t.Setenv("RUNLOG_DB_PW", "S3cretDbPw")
	j := schedJob("bjob-runlog", "db1")
	j.Conn.PasswordEnv = "RUNLOG_DB_PW"
	j = createDue(t, st, j, time.Now())

	var seen *backup.RunLog
	_, err := runTrackedBackupJob(ctx, st, j, func(ctx context.Context) error {
		seen = backup.RunLogFrom(ctx)
		seen.Printf("[mysqldump] connecting with password S3cretDbPw to mysql://bk:S3cretDbPw@db1/app")
		return errors.New("mysqldump failed: exit status 2: Access denied; you need (at least one of) the RELOAD privilege(s) (1227)")
	})
	if err == nil || seen == nil {
		t.Fatalf("run: err %v, log %v", err, seen)
	}
	runs, _ := st.ListBackupRuns(ctx, store.BackupRunFilter{JobID: j.ID})
	if len(runs) != 1 {
		t.Fatalf("runs = %+v", runs)
	}
	run, _, _ := st.GetBackupRun(ctx, runs[0].ID)
	if run.Status != string(backup.RunStatusFailed) || run.ErrorCode != backup.ErrCodePermission {
		t.Fatalf("run = %+v", run)
	}
	for _, want := range []string{"of job bjob-runlog (bjob-runlog) started: trigger schedule, attempt 1",
		"[mysqldump] connecting", "run failed: " + run.ID + " (permission)", "hint: Grant required database privileges"} {
		if !strings.Contains(run.Log, want) {
			t.Errorf("log lacks %q:\n%s", want, run.Log)
		}
	}
	if strings.Contains(run.Log, "S3cretDbPw") || strings.Contains(run.ErrorMessage, "S3cretDbPw") {
		t.Errorf("password stored:\n%s", run.Log)
	}

	// A successful run ends its log with its outcome.
	j, _, _ = st.GetBackupJob(ctx, j.ID)
	if _, err := runTrackedBackupJob(ctx, st, j, func(ctx context.Context) error {
		backup.RunLogFrom(ctx).Printf("uploaded 1.0 MiB")
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	runs, _ = st.ListBackupRuns(ctx, store.BackupRunFilter{JobID: j.ID, Status: backup.RunStatusSuccess})
	if len(runs) != 1 {
		t.Fatalf("runs = %+v", runs)
	}
	run, _, _ = st.GetBackupRun(ctx, runs[0].ID)
	if !strings.Contains(run.Log, "uploaded 1.0 MiB") || !strings.Contains(run.Log, "run "+run.ID+" success after") {
		t.Fatalf("log:\n%s", run.Log)
	}
}

func TestLogBackupJobPlan(t *testing.T) {
	l := backup.NewRunLog()
	j := schedJob("bjob-plan", "db1")
	j.Conn.Port, j.Conn.User, j.Repository = 3306, "bk", "repo-main"
	j.Compress, j.Compression, j.CompressLevel, j.Encrypt, j.BandwidthKBps = true, backup.CompressionGzip, 4, true, 2048
	logBackupJobPlan(l, j)
	out := l.String()
	for _, want := range []string{"mysqldump backup of s-bjob-plan (db1:3306) as bk, databases app",
		"repository repo-main, TLS default, compression gzip level 4, encryption on (AES-256-GCM), upload bandwidth 2048 KB/s"} {
		if !strings.Contains(out, want) {
			t.Errorf("plan lacks %q:\n%s", want, out)
		}
	}
	if got := retentionSummary(backup.RetentionPolicy{KeepLast: 3, KeepDaily: 7}); got != "keep last 3, daily 7" {
		t.Errorf("retention summary %q", got)
	}
}
