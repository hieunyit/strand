package runner

import (
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"strand/internal/backup"
	"strand/internal/web/store"
)

// forward mở một cổng cục bộ chuyển tiếp tới addr, như đầu local của một SSH tunnel.
func forward(t *testing.T, addr string) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				up, err := net.Dial("tcp", addr)
				if err != nil {
					return
				}
				defer up.Close()
				go func() { _, _ = io.Copy(up, c) }()
				_, _ = io.Copy(c, up)
			}()
		}
	}()
	return ln.Addr().(*net.TCPAddr).Port
}

// slowWrapper: như wrapper, nhưng chờ 6s trước khi chạy tool khi có file marker.
func slowWrapper(t *testing.T, tools, tool, container, inner, marker string, env ...string) {
	t.Helper()
	var b strings.Builder
	fmt.Fprintf(&b, "#!/bin/sh\nif [ -f %s ]; then sleep 6; fi\nexec docker exec -i", marker)
	for _, e := range append(env, "TZ") {
		b.WriteString(" -e " + e)
	}
	b.WriteString(" " + container + " " + inner + " \"$@\"\n")
	if err := os.WriteFile(filepath.Join(tools, tool), []byte(b.String()), 0o755); err != nil {
		t.Fatal(err)
	}
}

// overlapRestores chạy restore thứ nhất qua địa chỉ a (chậm trong tool), rồi restore thứ hai vào CÙNG server
// qua địa chỉ b; lệnh thứ hai phải bị từ chối.
func overlapRestores(t *testing.T, e *Env, rec backup.Record, a, b backup.ConnSpec, db1, db2, marker string) {
	t.Helper()
	ctx := context.Background()
	if err := os.WriteFile(marker, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	firstDone := make(chan error, 1)
	go func() {
		firstDone <- e.Restore(ctx, RestorePlan{Chain: []backup.Record{rec}}, RestoreTarget{Conn: a, Database: db1})
	}()
	time.Sleep(2 * time.Second) // lệnh đầu đã giữ khóa, đang chờ trong tool
	second := e.Restore(ctx, RestorePlan{Chain: []backup.Record{rec}}, RestoreTarget{Conn: b, Database: db2})
	if err := os.Remove(marker); err != nil {
		t.Fatal(err)
	}
	first := <-firstDone
	if first != nil {
		t.Fatalf("first restore: %v", first)
	}
	if second == nil || !strings.Contains(second.Error(), "another restore into") {
		t.Fatalf("restore into the same server through another address (%s:%d vs %s:%d) while one was running: %v",
			a.Host, a.Port, b.Host, b.Port, second)
	}
}

// Review enterprise: khóa restore từng theo host:port của kết nối. CLI thay host/port đích bằng đầu local của
// SSH tunnel trước khi tạo khóa, nên hai restore qua hai tunnel tới cùng DB (hai cổng local) có hai khóa và
// cùng chạy. Giờ khóa theo định danh của server: một cổng chuyển tiếp thứ hai tới cùng server bị từ chối.
func TestRestoreLockFollowsTheServerNotTheAddress(t *testing.T) {
	dir, tools, vars := pitrSetup(t)
	marker := filepath.Join(dir, "slow")

	t.Run("mysql", func(t *testing.T) {
		my := startMySQL(t, dir, "mysql:8.4")
		vars["MYSQL_BACKUP_PW"] = "rootpw"
		for k, v := range vars {
			t.Setenv(k, v)
		}
		wrapper(t, tools, "mysqldump", my.Container, "mysqldump", "MYSQL_PWD")
		slowWrapper(t, tools, "mysql", my.Container, "mysql", marker, "MYSQL_PWD")
		mustExec(t, my.DB, "CREATE DATABASE shop")
		mustExec(t, my.DB, "CREATE TABLE shop.orders (id INT PRIMARY KEY)")
		mustExec(t, my.DB, "INSERT INTO shop.orders VALUES (1), (2)")
		e := testEnv(t, vars, store.NewMem())
		conn := backup.ConnSpec{Host: "127.0.0.1", Port: my.Port, User: "root", PasswordEnv: "MYSQL_BACKUP_PW"}
		job := backup.Job{ID: "bjob-lockid-my", Name: "lockid my", EverySeconds: 3600, Bucket: "central-backups",
			JobOptions: backup.JobOptions{Method: backup.MethodMySQLDump, Source: "lockid-my", Conn: conn}}
		job.Conn.Databases = []string{"shop"}
		rec, err := e.RunJob(context.Background(), job)
		if err != nil || rec.Status != backup.StatusComplete {
			t.Fatalf("backup: %v %v", rec.Status, err)
		}
		other := conn
		other.Port = forward(t, fmt.Sprintf("127.0.0.1:%d", my.Port))
		overlapRestores(t, e, rec, conn, other, "shop_r1", "shop_r2", marker)
	})

	t.Run("postgres", func(t *testing.T) {
		pg := startPG(t, dir)
		vars["PG_BACKUP_PW"] = "pgpw"
		for k, v := range vars {
			t.Setenv(k, v)
		}
		wrapper(t, tools, "pg_dump", pg.Container, "pg_dump", "PGPASSWORD")
		slowWrapper(t, tools, "pg_restore", pg.Container, "pg_restore", marker, "PGPASSWORD")
		wrapper(t, tools, "psql", pg.Container, "psql", "PGPASSWORD")
		mustExec(t, pg.DB, "CREATE DATABASE shop")
		shop := waitSQL(t, "pgx", fmt.Sprintf("postgres://postgres:pgpw@127.0.0.1:%d/shop?sslmode=disable", pg.Port))
		mustExec(t, shop, "CREATE TABLE orders (id INT PRIMARY KEY)")
		mustExec(t, shop, "INSERT INTO orders VALUES (1), (2)")
		e := testEnv(t, vars, store.NewMem())
		conn := backup.ConnSpec{Host: "127.0.0.1", Port: pg.Port, User: "postgres", PasswordEnv: "PG_BACKUP_PW"}
		job := backup.Job{ID: "bjob-lockid-pg", Name: "lockid pg", EverySeconds: 3600, Bucket: "central-backups",
			JobOptions: backup.JobOptions{Method: backup.MethodPGDump, Source: "lockid-pg", Conn: conn}}
		job.Conn.Databases = []string{"shop"}
		rec, err := e.RunJob(context.Background(), job)
		if err != nil || rec.Status != backup.StatusComplete {
			t.Fatalf("backup: %v %v", rec.Status, err)
		}
		other := conn
		other.Port = forward(t, fmt.Sprintf("127.0.0.1:%d", pg.Port))
		overlapRestores(t, e, rec, conn, other, "shop_r1", "shop_r2", marker)
	})
}
