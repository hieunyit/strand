package runner

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"strand/internal/backup"
	"strand/internal/web/store"
)

// A verification or test restore that could not reach the repository or the scratch server recorded the
// backup as failed: the good backup then lost its retention keep slot and raised a verify_failed alert. An
// outage now records nothing (the command still reports it); a backup that is really damaged still fails.
func TestVerifyOutageRecordsNothing(t *testing.T) {
	requireDocker(t)
	dir := shared(t)
	tools := filepath.Join(dir, "tools")
	if err := os.Mkdir(tools, 0o755); err != nil {
		t.Fatal(err)
	}
	vars := startMinIO(t, dir, "central-backups")
	my := startMySQL(t, dir, "mysql:8.4")
	vars[EnvToolsDir] = tools
	vars["STRAND_BACKUP_TMPDIR"] = dir
	vars["MYSQL_BACKUP_PW"] = "rootpw"
	for k, v := range vars {
		t.Setenv(k, v)
	}
	wrapper(t, tools, "mysqldump", my.Container, "mysqldump", "MYSQL_PWD")
	wrapper(t, tools, "mysql", my.Container, "mysql", "MYSQL_PWD")
	for _, q := range []string{"CREATE DATABASE shop", "CREATE TABLE shop.orders (id INT PRIMARY KEY)", "INSERT INTO shop.orders VALUES (1),(2)"} {
		mustExec(t, my.DB, q)
	}
	ctx := context.Background()
	e := testEnv(t, vars, store.NewMem())
	job := backup.Job{ID: "bjob-outage", Name: "outage", EverySeconds: 3600, Bucket: "central-backups", Prefix: "prod",
		JobOptions: backup.JobOptions{Method: backup.MethodMySQLDump, Source: "mysql-prod",
			Conn:    backup.ConnSpec{Host: "127.0.0.1", Port: my.Port, User: "root", PasswordEnv: "MYSQL_BACKUP_PW", Databases: []string{"shop"}},
			Scratch: backup.ConnSpec{Host: "127.0.0.1", Port: my.Port, User: "root", PasswordEnv: "MYSQL_BACKUP_PW"}}}
	rec, err := e.RunJob(ctx, job)
	if err != nil {
		t.Fatal(err)
	}
	checks := func() []backup.CheckResult {
		t.Helper()
		cs, err := e.Catalog.Checks(ctx, rec.ID, 100)
		if err != nil {
			t.Fatal(err)
		}
		return cs
	}

	// The repository is unreachable.
	endpoint := vars["STRAND_BACKUP_S3_ENDPOINT"]
	vars["STRAND_BACKUP_S3_ENDPOINT"] = fmt.Sprintf("http://127.0.0.1:%d", freePort(t))
	if err := e.VerifyBackup(ctx, rec, true); err == nil || !errors.Is(err, ErrCheckIncomplete) {
		t.Fatalf("verify with the repository down: %v", err)
	}
	rep, err := e.VerifyJob(ctx, job, VerifyOptions{})
	if err != nil || len(rep.Failed) != 0 || len(rep.Unchecked) != 1 || rep.OK() {
		t.Fatalf("job verify with the repository down: %+v %v", rep, err)
	}
	if _, err := e.TestRestore(ctx, job); err == nil || !errors.Is(err, ErrCheckIncomplete) {
		t.Fatalf("test restore with the repository down: %v", err)
	}
	if cs := checks(); len(cs) != 0 {
		t.Fatalf("an outage recorded checks: %+v", cs)
	}
	vars["STRAND_BACKUP_S3_ENDPOINT"] = endpoint

	// The scratch server is unreachable.
	down := job
	down.Scratch.Port = freePort(t)
	if _, err := e.TestRestore(ctx, down); err == nil || !errors.Is(err, ErrCheckIncomplete) || !strings.Contains(err.Error(), "scratch server unreachable") {
		t.Fatalf("test restore with the scratch server down: %v", err)
	}
	if cs := checks(); len(cs) != 0 {
		t.Fatalf("an unreachable scratch server recorded checks: %+v", cs)
	}

	// Everything reachable: verified and test-restored.
	if err := e.VerifyBackup(ctx, rec, true); err != nil {
		t.Fatal(err)
	}
	if res, err := e.TestRestore(ctx, job); err != nil || res.Status != backup.CheckOK {
		t.Fatalf("test restore: %+v %v", res, err)
	}

	// A damaged payload still fails and is recorded.
	repo, err := e.OpenRecordRepository(ctx, rec)
	if err != nil {
		t.Fatal(err)
	}
	junk := bytes.Repeat([]byte("x"), int(rec.Bytes))
	if _, err := repo.Store.UploadWith(ctx, rec.ObjectKey, bytes.NewReader(junk), int64(len(junk)), "", repo.putOptions(0, 0, rec.CreatedAt)); err != nil {
		t.Fatal(err)
	}
	if err := e.VerifyBackup(ctx, rec, true); err == nil || errors.Is(err, ErrCheckIncomplete) {
		t.Fatalf("verify of a damaged payload: %v", err)
	}
	cs := checks()
	if len(cs) == 0 || cs[0].Status != backup.CheckFailed {
		t.Fatalf("damaged payload checks: %+v", cs)
	}
}
