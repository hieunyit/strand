package storetest

import (
	"context"
	"strings"
	"testing"
	"time"

	"strand/internal/backup"
	"strand/internal/web/store"
)

// Runs had no log (only an error message), a crashed run stayed "running" for ever and a cancel could
// overwrite a run that had just succeeded. A run now keeps its log, crash recovery closes it as interrupted,
// and FinishBackupRun only closes a running run.
func runBackupRunLogAndRecovery(t *testing.T, s store.Store) {
	ctx := context.Background()
	job := backup.Job{ID: "bjob-runlog", Name: "log", EverySeconds: 3600, Bucket: "central-backups",
		JobOptions: backup.JobOptions{Method: backup.MethodMySQLDump, Source: "src",
			Conn: backup.ConnSpec{Host: "127.0.0.1", Port: 3306, User: "root", PasswordEnv: "PW", Databases: []string{"app"}}}}
	must(t, s.CreateBackupJob(ctx, job))
	j, _, _ := s.GetBackupJob(ctx, job.ID)
	started, ok, err := s.BeginBackupJobRun(ctx, job.ID, j.UpdatedAt)
	if err != nil || !ok {
		t.Fatalf("begin: %v %v", ok, err)
	}
	must(t, s.CreateBackupRun(ctx, backup.Run{ID: "brun-log-1", JobID: job.ID, Trigger: backup.TriggerSchedule, StartedAt: started,
		Status: string(backup.RunStatusRunning), Attempt: 1}))

	// The log is stored with the run, returned by GetBackupRun and kept out of lists.
	text := "2026-11-30 10:00:00.000 started mysqldump\n2026-11-30 10:00:01.000 uploaded 1.0 MiB\n"
	if ok, err := s.SetBackupRunLog(ctx, "brun-log-1", text); err != nil || !ok {
		t.Fatalf("set log: %v %v", ok, err)
	}
	if ok, _ := s.SetBackupRunLog(ctx, "brun-missing", "x"); ok {
		t.Error("log stored for a missing run")
	}
	got, _, _ := s.GetBackupRun(ctx, "brun-log-1")
	if got.Log != text {
		t.Fatalf("log = %q", got.Log)
	}
	list, _ := s.ListBackupRuns(ctx, store.BackupRunFilter{JobID: job.ID})
	if len(list) != 1 || list[0].Log != "" {
		t.Fatalf("list = %+v (no log in lists)", list)
	}

	// The process dies: recovering the job closes its run too.
	running, _, _ := s.GetBackupJob(ctx, job.ID)
	if ok, err := s.RecoverBackupJobRun(ctx, job.ID, running.UpdatedAt); err != nil || !ok {
		t.Fatalf("recover: %v %v", ok, err)
	}
	got, _, _ = s.GetBackupRun(ctx, "brun-log-1")
	if got.Status != string(backup.RunStatusInterrupted) || got.FinishedAt == nil || got.ErrorMessage != store.RunInterruptedMessage ||
		!strings.HasPrefix(got.Log, text) || !strings.Contains(got.Log, store.RunInterruptedMessage) {
		t.Fatalf("recovered run = %+v", got)
	}
	// A late finish from the dead process (or a cancel) does not reopen or rewrite it.
	if _, ok, err := s.FinishBackupRun(ctx, "brun-log-1", time.Now().UTC(), backup.RunStatusSuccess, 1, 1, time.Second, "bkp-x", "", ""); err != nil || ok {
		t.Fatalf("finish after recovery: ok=%v err=%v", ok, err)
	}

	// A run that succeeded is not turned into a cancelled one.
	rec, _, _ := s.GetBackupJob(ctx, job.ID)
	started, _, _ = s.BeginBackupJobRun(ctx, job.ID, rec.UpdatedAt)
	must(t, s.CreateBackupRun(ctx, backup.Run{ID: "brun-log-2", JobID: job.ID, Trigger: backup.TriggerManual, StartedAt: started,
		Status: string(backup.RunStatusRunning), Attempt: 1}))
	if _, ok, err := s.FinishBackupRun(ctx, "brun-log-2", time.Now().UTC(), backup.RunStatusSuccess, 10, 5, time.Second, "bkp-ok", "", ""); err != nil || !ok {
		t.Fatalf("finish: %v %v", ok, err)
	}
	if _, ok, _ := s.FinishBackupRun(ctx, "brun-log-2", time.Now().UTC(), string(backup.RunStatusCancelled), 0, 0, time.Second, "", backup.ErrCodeCancelled, "cancelled by operator"); ok {
		t.Fatal("cancel overwrote a finished run")
	}
	got, _, _ = s.GetBackupRun(ctx, "brun-log-2")
	if got.Status != backup.RunStatusSuccess || got.BackupID != "bkp-ok" || got.ErrorCode != "" {
		t.Fatalf("finished run = %+v", got)
	}
}
