package web

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"strand/internal/backup"
)

type failingCancelRunner struct{ *FileJobRunner }

func (failingCancelRunner) Cancel(string) error { return errors.New("signal refused") }

// startCancellableRun starts a real child process for an enabled job and records it as a running run
// owned by this instance. It returns the process id and the job's next_run_at before any cancel.
func startCancellableRun(t *testing.T, e *cpEnv, wrap func(*FileJobRunner) JobRunner) (string, *time.Time) {
	t.Helper()
	ctx := context.Background()
	job := backup.Job{ID: "bjob-cancel-audit", Name: "to cancel", Enabled: true, EverySeconds: 3600, Bucket: "central-backups",
		JobOptions: backup.JobOptions{Method: backup.MethodMySQLDump, Source: "src-cancel", Conn: backup.ConnSpec{Host: "h", Databases: []string{"app"}}}}
	if err := e.st.CreateBackupJob(ctx, job); err != nil {
		t.Fatal(err)
	}
	due := e.srv.now().UTC().Add(-time.Minute).Truncate(time.Second)
	cur, _, _ := e.st.GetBackupJob(ctx, job.ID)
	if moved, err := e.st.SetBackupJobNextRun(ctx, job.ID, cur.UpdatedAt, due); err != nil || !moved {
		t.Fatalf("set next run: %v %v", moved, err)
	}
	runner, _, dir := newRunner(t)
	hold := filepath.Join(dir, "hold")
	if err := os.WriteFile(hold, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Remove(hold) })
	e.srv.SetJobRunner(wrap(runner))
	id, err := runner.Start(ctx, JobSpec{Pipeline: backupJobRunPipeline(job.ID), Kind: "backup-run"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = runner.Cancel(id) })
	waitFor(t, "backup child launch identity", func() bool {
		process, ok := runner.Get(id)
		return ok && jobProcessMatches(process.PID, id, runner.bin, runner.logPath(id))
	})
	e.srv.trackBackupProcess(id)
	if err := e.st.CreateBackupRun(ctx, backup.Run{ID: "brun-cancel-audit", JobID: job.ID, Trigger: backup.TriggerManual, StartedAt: e.srv.now().UTC(),
		Status: string(backup.RunStatusRunning), ProcessID: id}); err != nil {
		t.Fatal(err)
	}
	cur, _, _ = e.st.GetBackupJob(ctx, job.ID)
	return id, cur.NextRunAt
}

func sameTime(a, b *time.Time) bool {
	return (a == nil && b == nil) || (a != nil && b != nil && a.Equal(*b))
}

// Cancelling a run was audited only after the process was killed, and the audit error was ignored: with
// the audit log unavailable the run was still killed. The cancel is now refused before anything changes.
func TestBackupRunCancelAuditsFirstFailClosed(t *testing.T) {
	e := newP56Env(t, nil)
	a := e.admin()
	id, before := startCancellableRun(t, e, func(r *FileJobRunner) JobRunner { return r })
	e.srv.audit.Close()
	a.must("POST", "/api/v1/backup-runs/brun-cancel-audit/cancel", nil, 500)
	if process, ok := e.srv.jobRunner().Get(id); !ok || !process.Running {
		t.Fatal("the run was killed without an audit record")
	}
	if run, _, _ := e.st.GetBackupRun(context.Background(), "brun-cancel-audit"); run.Status != string(backup.RunStatusRunning) {
		t.Fatalf("run status = %s", run.Status)
	}
	if job, _, _ := e.st.GetBackupJob(context.Background(), "bjob-cancel-audit"); !sameTime(job.NextRunAt, before) {
		t.Fatalf("next run moved from %v to %v by a refused cancel", before, job.NextRunAt)
	}
}

// The job's next run was moved to the following slot before the cancel was attempted, so a cancel that
// failed still skipped a scheduled backup. It now moves only after a successful cancel.
func TestBackupRunCancelFailureKeepsNextRun(t *testing.T) {
	e := newP56Env(t, nil)
	a := e.admin()
	_, before := startCancellableRun(t, e, func(r *FileJobRunner) JobRunner { return failingCancelRunner{r} })
	a.must("POST", "/api/v1/backup-runs/brun-cancel-audit/cancel", nil, 409)
	if job, _, _ := e.st.GetBackupJob(context.Background(), "bjob-cancel-audit"); !sameTime(job.NextRunAt, before) {
		t.Fatalf("next run moved from %v to %v by a failed cancel", before, job.NextRunAt)
	}
	// A successful cancel moves it past now.
	e.srv.SetJobRunner(e.srv.jobRunner().(failingCancelRunner).FileJobRunner)
	a.must("POST", "/api/v1/backup-runs/brun-cancel-audit/cancel", nil, 200)
	if job, _, _ := e.st.GetBackupJob(context.Background(), "bjob-cancel-audit"); job.NextRunAt == nil || !job.NextRunAt.After(e.srv.now()) {
		t.Fatalf("next run after a cancel = %v", job.NextRunAt)
	}
}
