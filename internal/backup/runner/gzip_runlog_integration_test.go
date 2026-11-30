package runner

import (
	"bytes"
	"compress/gzip"
	"context"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"strand/internal/backup"
	"strand/internal/web/store"
)

// A gzip-compressed backup was impossible (zstd inside Strand's sbk1 only) and a run logged two lines. Now
// a gzip job without encryption stores a standard dump.sql.gz that gunzip opens, and the run logs every
// step: the tool command (no password), the tool's own output, progress, upload, verification, manifest.
func TestGzipBackupIsStandardFileWithDetailedLog(t *testing.T) {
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
	mustExec(t, my.DB, "CREATE DATABASE shop")
	mustExec(t, my.DB, "CREATE TABLE shop.orders (id INT PRIMARY KEY, note TEXT)")
	for i := 0; i < 200; i++ {
		mustExec(t, my.DB, "INSERT INTO shop.orders VALUES (?, REPEAT('gzip me ', 200))", i)
	}

	e := testEnv(t, vars, store.NewMem())
	log := &syncBuffer{}
	e.Log, e.ProgressEvery = log, time.Millisecond
	job := backup.Job{ID: "bjob-gz", Name: "gz", EverySeconds: 3600, Bucket: "central-backups", Prefix: "prod",
		JobOptions: backup.JobOptions{Method: backup.MethodMySQLDump, Source: "mysql-prod", Compress: true, Compression: backup.CompressionGzip,
			Conn:      backup.ConnSpec{Host: "127.0.0.1", Port: my.Port, User: "root", PasswordEnv: "MYSQL_BACKUP_PW", Databases: []string{"shop"}},
			Retention: backup.RetentionPolicy{KeepLast: 5}}}
	if err := backup.ValidateJob(job); err != nil {
		t.Fatal(err)
	}
	rec, err := e.RunJob(context.Background(), job)
	if err != nil {
		t.Fatal(err)
	}
	if rec.Status != backup.StatusComplete || rec.Format != backup.FormatGzip || rec.Compression != backup.CompressionGzip ||
		!strings.HasSuffix(rec.ObjectKey, "/dump.sql.gz") || rec.Bytes >= rec.PlainBytes {
		t.Fatalf("record = %+v", rec)
	}

	// The stored object is a plain gzip file.
	repo, err := e.OpenRecordRepository(context.Background(), rec)
	if err != nil {
		t.Fatal(err)
	}
	raw, _, err := repo.Store.DownloadVerifiedVersion(context.Background(), rec.ObjectKey, rec.VersionID, rec.Bytes, rec.SHA256)
	if err != nil {
		t.Fatal(err)
	}
	stored, err := io.ReadAll(raw)
	raw.Close()
	if err != nil {
		t.Fatal(err)
	}
	zr, err := gzip.NewReader(bytes.NewReader(stored))
	if err != nil {
		t.Fatalf("stored object is not gzip: %v", err)
	}
	sql, err := io.ReadAll(zr)
	if err != nil || !bytes.Contains(sql, []byte("CREATE TABLE `orders`")) || !bytes.Contains(sql, []byte("-- Dump completed")) {
		t.Fatalf("gunzip: %v (%d bytes)", err, len(sql))
	}
	// Strand reads it back (restore, verify, download) to the same bytes.
	if got := readPayload(t, e, rec); !bytes.Equal(got, sql) {
		t.Fatal("decoded payload differs from gunzip")
	}

	out := log.String()
	for _, want := range []string{
		"repository ", "(format gzip, compression gzip)",
		"started mysqldump (pid ", "--single-transaction", "mysqldump finished after",
		"progress: ", "uploaded ", "x smaller", "verifying s3://central-backups/", "read-back verification ok",
		"manifest written: s3://central-backups/", "complete: ", "dump header: binlog ",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("log lacks %q:\n%s", want, out)
		}
	}
	if strings.Contains(out, "rootpw") {
		t.Errorf("log shows the password:\n%s", out)
	}
}
