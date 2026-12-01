package main

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/spf13/cobra"

	"strand/internal/backup"
	"strand/internal/backup/runner"
	"strand/internal/objectstore"
	"strand/internal/testutil"
	"strand/internal/web/store"
)

// A backup whose copy to the replication repository failed used to fail the whole run: the job counted a
// failure, was retried with another full backup and alerted as if no backup existed. The run is now
// partial (backup kept, no retry, no failure counted) and the next run copies the backup that is still
// missing from the replication repository.
func TestReplicationFailureIsPartialAndCaughtUp(t *testing.T) {
	if testing.Short() {
		t.Skip("integration test (-short)")
	}
	if _, err := exec.LookPath("docker"); err != nil {
		t.Fatalf("docker is required: %v", err)
	}
	ctx := context.Background()
	dsn := testutil.NewPostgresDSN(t)
	endpoint := testutil.MinIOEndpoint(t)
	suffix := randHex(t)
	mainBucket, copyBucket := "bkmain-"+suffix, "bkcopy-"+suffix
	for _, k := range []string{"STRAND_BACKUP_S3_", "STRAND_BACKUP_REPO_COPY_"} {
		t.Setenv(k+"ACCESS_KEY", "minioadmin")
		t.Setenv(k+"SECRET_KEY", "minioadmin")
		t.Setenv(k+"ALLOW_INSECURE_LOCAL", "true")
	}
	t.Setenv("STRAND_BACKUP_S3_ENDPOINT", endpoint)
	// The replication repository is unreachable for the first run.
	t.Setenv("STRAND_BACKUP_REPO_COPY_ENDPOINT", "http://127.0.0.1:"+closedPort(t))
	t.Setenv("STRAND_BACKUP_TMPDIR", t.TempDir())
	newBucket(t, endpoint, mainBucket)

	my := startHostMySQL(t)
	tools := t.TempDir()
	script := "#!/bin/sh\nexec docker exec -i -e MYSQL_PWD -e TZ " + my.name + " mysqldump \"$@\"\n"
	if err := os.WriteFile(filepath.Join(tools, "mysqldump"), []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv(runner.EnvToolsDir, tools)
	t.Setenv("PARTIAL_MYSQL_PW", "rootpw")
	for _, q := range []string{"CREATE DATABASE shop", "CREATE TABLE shop.orders (id INT PRIMARY KEY)", "INSERT INTO shop.orders VALUES (1)"} {
		if _, err := my.db.Exec(q); err != nil {
			t.Fatal(err)
		}
	}

	st, err := store.Open(ctx, dsn, store.OpenOptions{MaxWait: 10 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	for _, r := range []backup.Repo{
		{ID: "repo-main-" + suffix, Name: "main " + suffix, SecretMode: backup.RepoSecretEnv, EnvPrefix: "STRAND_BACKUP_S3_", Bucket: mainBucket},
		{ID: "repo-copy-" + suffix, Name: "copy " + suffix, SecretMode: backup.RepoSecretEnv, EnvPrefix: "STRAND_BACKUP_REPO_COPY_", Bucket: copyBucket},
	} {
		if err := st.CreateBackupRepo(ctx, r); err != nil {
			t.Fatal(err)
		}
	}
	job := backup.Job{ID: "bjob-partial-" + suffix, Name: "partial " + suffix, EverySeconds: 86400, Enabled: true, RetryMax: 3, RetryBackoffSeconds: 60, JobOptions: backup.JobOptions{
		Method: backup.MethodMySQLDump, Source: "shop-" + suffix, Repository: "repo-main-" + suffix, ReplicateTo: "repo-copy-" + suffix,
		Conn: backup.ConnSpec{Host: "127.0.0.1", Port: my.port, User: "root", PasswordEnv: "PARTIAL_MYSQL_PW", Databases: []string{"shop"}}}}
	if err := backup.ValidateJob(job); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateBackupJob(ctx, job); err != nil {
		t.Fatal(err)
	}
	runOnce := func() error {
		t.Helper()
		j, ok, err := st.GetBackupJob(ctx, job.ID)
		if err != nil || !ok {
			t.Fatalf("get job: %v %v", ok, err)
		}
		return runManagedBuiltinJob(ctx, &cobra.Command{}, st, j, false)
	}
	lastRun := func() backup.Run {
		t.Helper()
		runs, err := st.ListBackupRuns(ctx, store.BackupRunFilter{JobID: job.ID, Limit: 1})
		if err != nil || len(runs) != 1 {
			t.Fatalf("runs: %v %v", runs, err)
		}
		r, _, err := st.GetBackupRun(ctx, runs[0].ID)
		if err != nil {
			t.Fatal(err)
		}
		return r
	}

	started := time.Now()
	// The command still reports the failed copy; the run and the job record it as partial.
	if err := runOnce(); err == nil || !strings.Contains(err.Error(), "replication to repo-copy-"+suffix+" failed") {
		t.Fatalf("first run: %v", err)
	}
	first := lastRun()
	if first.Status != backup.RunStatusPartial || first.BackupID == "" || !strings.Contains(first.Log, "copy failed") {
		t.Fatalf("first run = status %s backup %q\n%s", first.Status, first.BackupID, first.Log)
	}
	j, _, _ := st.GetBackupJob(ctx, job.ID)
	if j.LastRunStatus != backup.RunStatusPartialRun || j.ConsecutiveFailures != 0 {
		t.Fatalf("job after a partial run: status %s, %d consecutive failures", j.LastRunStatus, j.ConsecutiveFailures)
	}
	// No retry with another full backup: the next run is the regular one.
	if j.NextRunAt == nil || j.NextRunAt.Before(started.Add(12*time.Hour)) {
		t.Fatalf("partial run scheduled a retry: next run %v", j.NextRunAt)
	}
	cat, err := backup.NewCatalog(st)
	if err != nil {
		t.Fatal(err)
	}
	if rec, ok, err := cat.Get(ctx, first.BackupID); err != nil || !ok || rec.Status != backup.StatusComplete {
		t.Fatalf("backup of the partial run: %+v %v %v", rec, ok, err)
	}

	// The replication repository comes back: the next run copies its own backup and the missing one.
	t.Setenv("STRAND_BACKUP_REPO_COPY_ENDPOINT", endpoint)
	newBucket(t, endpoint, copyBucket)
	if err := runOnce(); err != nil {
		t.Fatalf("second run: %v", err)
	}
	second := lastRun()
	if second.Status != backup.RunStatusSuccess || !strings.Contains(second.Log, "from partial run "+first.ID) {
		t.Fatalf("second run = %s\n%s", second.Status, second.Log)
	}
	copies, err := cat.ListAll(ctx, backup.Filter{JobID: job.ID, Repository: "repo-copy-" + suffix, Status: backup.StatusComplete}, 0)
	if err != nil {
		t.Fatal(err)
	}
	of := map[string]bool{}
	for _, c := range copies {
		of[c.CopyOf] = true
	}
	if len(copies) != 2 || !of[first.BackupID] || !of[second.BackupID] {
		t.Fatalf("copies in the replication repository: %d, of %v (want %s and %s)", len(copies), of, first.BackupID, second.BackupID)
	}
	// A third run does not copy the caught-up backup again.
	if err := runOnce(); err != nil {
		t.Fatalf("third run: %v", err)
	}
	if third := lastRun(); strings.Contains(third.Log, "from partial run") {
		t.Fatalf("third run copied again:\n%s", third.Log)
	}
}

func randHex(t *testing.T) string {
	var b [4]byte
	if _, err := rand.Read(b[:]); err != nil {
		t.Fatal(err)
	}
	return hex.EncodeToString(b[:])
}

// closedPort returns a loopback port nothing listens on.
func closedPort(t *testing.T) string {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	_, p, _ := net.SplitHostPort(l.Addr().String())
	l.Close()
	return p
}

func newBucket(t *testing.T, endpoint, bucket string) {
	t.Helper()
	obj, err := objectstore.New(objectstore.Config{Endpoint: endpoint, Bucket: bucket, AccessKey: "minioadmin", SecretKey: "minioadmin", AllowInsecureLocal: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := obj.CreateBucket(context.Background()); err != nil {
		t.Fatal(err)
	}
}

type hostMySQL struct {
	name string
	port int
	db   *sql.DB
}

// startHostMySQL runs MySQL 8.4 on the host network, so a mysqldump run inside its container (docker exec)
// reaches it at the address the job uses.
func startHostMySQL(t *testing.T) hostMySQL {
	t.Helper()
	p := closedPort(t)
	prefix := os.Getenv("STRAND_TEST_CONTAINER_PREFIX")
	if prefix == "" {
		prefix = "strand-test"
	}
	name := fmt.Sprintf("%s-partial-mysql-%d", prefix, os.Getpid())
	_ = exec.Command("docker", "rm", "-f", name).Run()
	out, err := exec.Command("docker", "run", "-d", "--name", name, "--network", "host", "-e", "MYSQL_ROOT_PASSWORD=rootpw", "mysql:8.4",
		"--port="+p, "--mysqlx=OFF", "--gtid-mode=ON", "--enforce-gtid-consistency=ON", "--server-id=1", "--log-bin=binlog",
		"--binlog-format=ROW", "--skip-name-resolve").CombinedOutput()
	if err != nil {
		t.Fatalf("start mysql: %v\n%s", err, out)
	}
	t.Cleanup(func() { _ = exec.Command("docker", "rm", "-f", "-v", name).Run() })
	db, err := sql.Open("mysql", "root:rootpw@tcp(127.0.0.1:"+p+")/")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	deadline := time.Now().Add(3 * time.Minute)
	for db.Ping() != nil {
		if time.Now().After(deadline) {
			t.Fatal("mysql did not start")
		}
		time.Sleep(time.Second)
	}
	var port int
	fmt.Sscan(p, &port)
	return hostMySQL{name: name, port: port, db: db}
}
