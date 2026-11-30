package runner

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"strand/internal/backup"
	"strand/internal/web/store"
)

// "All databases" ran mysqldump --all-databases, so every backup also carried mysql, sys, the InnoDB Cluster
// metadata, a managed service's db_default and Strand's own metadata databases. It now dumps the
// application databases found when the job runs (one created after the job was saved included) and records
// what it left out.
func TestAllDatabasesLeavesOutSystemAndStrandDatabases(t *testing.T) {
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
	for _, q := range []string{
		"CREATE DATABASE shop", "CREATE TABLE shop.orders (id INT PRIMARY KEY)", "INSERT INTO shop.orders VALUES (1)",
		"CREATE DATABASE crm", "CREATE TABLE crm.contacts (id INT PRIMARY KEY)",
		// an application database that also holds Strand tables stays in
		"CREATE TABLE crm._strand_checkpoint (id INT PRIMARY KEY)",
		"CREATE DATABASE mysql_innodb_cluster_metadata", "CREATE TABLE mysql_innodb_cluster_metadata.clusters (id INT PRIMARY KEY)",
		"CREATE DATABASE db_default", "CREATE TABLE db_default.t (id INT PRIMARY KEY)",
		"CREATE DATABASE strand", "CREATE TABLE strand._strand_checkpoint (id INT PRIMARY KEY)",
		// a pipeline's metadata database under another name: only _strand_ tables
		"CREATE DATABASE orders_meta", "CREATE TABLE orders_meta._strand_checkpoint (id INT PRIMARY KEY)", "CREATE TABLE orders_meta._strand_promote (id INT PRIMARY KEY)",
	} {
		mustExec(t, my.DB, q)
	}

	// What a connection test lists, and what it says it left out.
	apps, excluded, err := backup.SplitMySQLDatabases(context.Background(), my.DB)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(apps, []string{"crm", "shop"}) {
		t.Errorf("application databases = %v", apps)
	}
	for _, d := range []string{"db_default", "information_schema", "mysql", "mysql_innodb_cluster_metadata", "orders_meta", "performance_schema", "strand", "sys"} {
		if !strings.Contains(","+strings.Join(excluded, ",")+",", ","+d+",") {
			t.Errorf("%s not left out: %v", d, excluded)
		}
	}

	e := testEnv(t, vars, store.NewMem())
	job := backup.Job{ID: "bjob-all", Name: "all", EverySeconds: 3600, Bucket: "central-backups", Prefix: "prod",
		JobOptions: backup.JobOptions{Method: backup.MethodMySQLDump, Source: "mysql-prod",
			Conn:      backup.ConnSpec{Host: "127.0.0.1", Port: my.Port, User: "root", PasswordEnv: "MYSQL_BACKUP_PW"},
			Retention: backup.RetentionPolicy{KeepLast: 5}}}
	if err := backup.ValidateJob(job); err != nil {
		t.Fatal(err)
	}
	// A database created after the job was saved is part of "all databases".
	mustExec(t, my.DB, "CREATE DATABASE billing")
	mustExec(t, my.DB, "CREATE TABLE billing.invoices (id INT PRIMARY KEY)")
	rec, err := e.RunJob(context.Background(), job)
	if err != nil {
		t.Fatal(err)
	}
	if rec.Status != backup.StatusComplete {
		t.Fatalf("record = %+v", rec)
	}
	dump := readPayload(t, e, rec)
	for _, d := range []string{"shop", "crm", "billing"} {
		if !bytes.Contains(dump, []byte("CREATE DATABASE /*!32312 IF NOT EXISTS*/ `"+d+"`")) {
			t.Errorf("dump lacks database %s", d)
		}
	}
	for _, d := range []string{"mysql", "sys", "mysql_innodb_cluster_metadata", "db_default", "strand", "orders_meta"} {
		if bytes.Contains(dump, []byte("CREATE DATABASE /*!32312 IF NOT EXISTS*/ `"+d+"`")) || bytes.Contains(dump, []byte("USE `"+d+"`")) {
			t.Errorf("dump contains database %s", d)
		}
	}
	if rec.Details["database_scope"] != "all" || rec.Details["databases"] != "" {
		t.Errorf("scope details = %v", rec.Details)
	}
	if got := rec.Details["databases_excluded"]; got != "db_default,mysql,mysql_innodb_cluster_metadata,orders_meta,strand,sys" {
		t.Errorf("databases_excluded = %q", got)
	}
}
