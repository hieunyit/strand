package web

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"strand/internal/backup"
	"strand/internal/web/store"
)

// A run's log was only reachable through the scheduler's process log, while that process was still known
// to this Web instance. Every run now has a page and an API with its own stored log.
func TestBackupRunLogPageAndAPI(t *testing.T) {
	st := store.NewMem()
	ctx := context.Background()
	job := backup.Job{ID: "bjob-rl", Name: "orders-nightly", Enabled: false, EverySeconds: 86400, Bucket: "central-backups",
		JobOptions: backup.JobOptions{Source: "mysql-prod", Method: backup.MethodMySQLDump,
			Conn: backup.ConnSpec{Host: "127.0.0.1", Port: 3306, User: "backup", PasswordEnv: "MYSQL_PWD", Databases: []string{"shop"}}}}
	if err := st.CreateBackupJob(ctx, job); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC().Truncate(time.Second)
	if err := st.CreateBackupRun(ctx, backup.Run{ID: "brun-rl-1", JobID: job.ID, Trigger: backup.TriggerManual, StartedAt: now.Add(-time.Minute),
		Status: string(backup.RunStatusRunning), Attempt: 1}); err != nil {
		t.Fatal(err)
	}
	logText := "2026-11-30 10:00:00.000 started mysqldump (pid 42): /usr/bin/mysqldump --single-transaction <shop>\n" +
		"2026-11-30 10:00:30.000 progress: 1.5 GiB read from mysqldump in 30s (51.2 MiB/s)\n"
	if _, err := st.SetBackupRunLog(ctx, "brun-rl-1", logText); err != nil {
		t.Fatal(err)
	}
	e := dbEnv(t, st, nil, nil)
	c, _ := e.loginOK()

	resp, body := e.do(c, "GET", "/backups/runs/brun-rl-1", "", nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("run page: %d", resp.StatusCode)
	}
	for _, want := range []string{"orders-nightly", "progress: 1.5 GiB read from mysqldump", "--single-transaction &lt;shop&gt;",
		"Refreshes every 5 seconds", `href="/backups/jobs/bjob-rl?tab=runs"`} {
		if !strings.Contains(body, want) {
			t.Errorf("run page lacks %q", want)
		}
	}
	if resp, _ := e.do(c, "GET", "/backups/runs/brun-nope", "", nil); resp.StatusCode != http.StatusNotFound {
		t.Errorf("missing run: %d", resp.StatusCode)
	}

	// The runs tab links every run to its log.
	_, body = e.do(c, "GET", "/backups/jobs/"+job.ID+"?tab=runs", "", nil)
	if !strings.Contains(body, `href="/backups/runs/brun-rl-1"`) {
		t.Error("runs tab has no link to the run log")
	}

	// API: the run with its log; lists stay without it.
	resp, body = e.do(c, "GET", "/api/v1/backup-runs/brun-rl-1", "", nil)
	var got map[string]any
	if resp.StatusCode != http.StatusOK || json.Unmarshal([]byte(body), &got) != nil || got["log"] != logText || got["status"] != "running" {
		t.Fatalf("API run: %d %s", resp.StatusCode, body)
	}
	_, body = e.do(c, "GET", "/api/v1/backup-jobs/"+job.ID+"/runs", "", nil)
	if strings.Contains(body, "progress: 1.5 GiB") {
		t.Error("run list carries the log")
	}
}

// Compression is chosen per job (zstd or gzip); an unknown algorithm is refused.
func TestBackupJobCompressionAlgorithm(t *testing.T) {
	st := store.NewMem()
	e := dbEnv(t, st, nil, nil)
	c, csrf := e.loginOK()
	post := func(compression string) (int, string) {
		b, _ := json.Marshal(map[string]any{"name": "gz-" + compression, "method": "mysqldump", "every_seconds": 3600, "bucket": "central-backups",
			"source": "src", "compress": true, "compression": compression,
			"conn": map[string]any{"host": "127.0.0.1", "port": 3306, "user": "root", "password_env": "PW", "databases": []string{"app"}}})
		resp, body := e.do(c, "POST", "/api/v1/backup-jobs", string(b), map[string]string{"X-CSRF-Token": csrf, "Content-Type": "application/json"})
		return resp.StatusCode, body
	}
	if code, body := post("lz4"); code != http.StatusBadRequest || !strings.Contains(body, "compression must be one of zstd, gzip") {
		t.Fatalf("lz4: %d %s", code, body)
	}
	code, body := post("gzip")
	if code != http.StatusCreated && code != http.StatusOK {
		t.Fatalf("gzip: %d %s", code, body)
	}
	jobs, _ := st.ListBackupJobs(context.Background())
	if len(jobs) != 1 || jobs[0].Compression != backup.CompressionGzip || !jobs[0].Compress {
		t.Fatalf("jobs = %+v", jobs)
	}
	_, page := e.do(c, "GET", "/backups/jobs/"+jobs[0].ID+"?tab=settings", "", nil)
	if !strings.Contains(page, "gzip (standard .gz file)") && !strings.Contains(page, "Yes (gzip)") {
		t.Error("job page does not show the compression algorithm")
	}
}
