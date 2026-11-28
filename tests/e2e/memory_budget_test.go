package e2e

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"
)

// Review OOM: target chậm (writer bị khóa) trong khi source có backlog nhiều Txn cỡ vừa (1 MiB, dưới ngưỡng
// tràn đĩa 64 MiB nên nằm trong RAM). Trước đây Txn đã sẵn sàng ra khỏi trần sched MaxPendingBytes
// (512 MiB) và hàng đợi chỉ giới hạn theo số Txn (2.048 + 128 + 128), nên Strand giữ cả backlog trong RAM.
// Giờ mọi Txn đã nhận mà chưa ghi xong tính vào trần, và event đã đọc / Txn chờ router có trần byte riêng.
// Đo trên máy dev: code cũ 2.270 MiB với backlog 1.200 MiB (tăng theo backlog); code mới ~1.050 MiB với
// backlog 1.200 MiB và ~1.200 MiB với 2.400 MiB. Trần 1.536 MiB (STRAND_E2E_MEM_RSS_MB để đổi).
func TestMEM_E2E_SlowTargetKeepsMediumTxnsWithinBudget(t *testing.T) {
	n := envInt("STRAND_E2E_MEM_TXNS", 1500)
	hwm := mysqlSlowTargetBacklogRSS(t, "", n)
	limit := int64(envInt("STRAND_E2E_MEM_RSS_MB", 1536))
	if hwm>>10 > limit {
		t.Fatalf("strand held %d MiB with a slow target and a %d MiB backlog of 1 MiB txns (limit %d MiB)",
			hwm>>10, n, limit)
	}
}

// resources.memory.soft thành giới hạn bộ nhớ của Go (GOMEMLIMIT): trước đây khóa này chỉ có cảnh
// báo "chưa thi hành", GC chạy theo GOGC nên RSS ~ gấp đôi phần dữ liệu đang giữ. Với soft 512 MiB,
// GC chạy dày hơn khi heap tới gần giới hạn nên RSS đỉnh thấp hơn rõ rệt cùng backlog.
// Đo (backlog 1.200 MiB, soft 512 MiB): code cũ 1.186 MiB; code mới 592-594 MiB, thời gian bắt kịp như nhau.
// Trần 800 MiB (STRAND_E2E_MEM_SOFT_RSS_MB để đổi).
func TestMEM_E2E_MemorySoftLimitBoundsRSS(t *testing.T) {
	n := envInt("STRAND_E2E_MEM_TXNS", 1200)
	hwm := mysqlSlowTargetBacklogRSS(t, "512MiB", n)
	limit := int64(envInt("STRAND_E2E_MEM_SOFT_RSS_MB", 800))
	if hwm>>10 > limit {
		t.Fatalf("strand held %d MiB with resources.memory.soft 512MiB, a slow target and a %d MiB backlog of 1 MiB txns (limit %d MiB)",
			hwm>>10, n, limit)
	}
}

// mysqlSlowTargetBacklogRSS: backlog n Txn 1 MiB ở source MySQL, target bị khóa 30s rồi thả; trả RSS đỉnh (KiB).
func mysqlSlowTargetBacklogRSS(t *testing.T, memSoft string, n int) int64 {
	t.Helper()
	src, dst := newPair(t)
	for _, n := range []*mysqlNode{src, dst} {
		n.exec(t, "CREATE TABLE app.blobs (id BIGINT PRIMARY KEY, b LONGBLOB NOT NULL)")
	}
	cfg := strandCfg{Name: "e2e-mem", SourceDSN: src.RootDSN, TargetDSN: dst.RootDSN + "strand",
		Include: []string{"app.blobs"}, Dir: testDir(t), MemorySoft: memSoft}
	path := cfg.write(t)
	p := startStrand(t, path)
	waitSynced(t, &cfg, p, 3*time.Minute)
	if code := p.stop(t); code != 0 {
		t.Fatalf("stop: exit %d\n%s", code, p.tail())
	}

	for i := 1; i <= n; i++ {
		src.exec(t, fmt.Sprintf("INSERT INTO app.blobs VALUES (%d, REPEAT('x', 1048576))", i))
	}
	backlogMiB := n

	// Target chậm: một phiên giữ gap lock tới vô cực, mọi INSERT của writer chờ.
	ctx := context.Background()
	lockConn, err := dst.DB.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer lockConn.Close()
	for _, q := range []string{"BEGIN", "SELECT id FROM app.blobs WHERE id > 0 FOR UPDATE"} {
		if _, err := lockConn.ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	p = startStrand(t, path)
	rss := startRSSSampler(p.cmd.Process.Pid)
	time.Sleep(30 * time.Second)
	if _, err := lockConn.ExecContext(ctx, "ROLLBACK"); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Minute)
	for scRows(t, dst, "app.blobs") != n {
		if p.exited() || time.Now().After(deadline) {
			rss.finish(p.cmd.Process.Pid)
			t.Fatalf("target did not catch up (exited=%v)\n%s", p.exited(), p.tail())
		}
		time.Sleep(time.Second)
	}
	hwm, maxRSS, samples := rss.finish(p.cmd.Process.Pid)
	if samples == 0 || hwm <= 0 {
		t.Fatalf("no RSS measurement of strand (pid %d): %d samples, peak %d KiB; cannot check the memory budget", p.cmd.Process.Pid, samples, hwm)
	}
	if code := p.stop(t); code != 0 {
		t.Fatalf("stop: exit %d\n%s", code, p.tail())
	}
	t.Logf("backlog %d MiB in %d txns, memory.soft %q; strand RSS peak (VmHWM) %d MiB, max sampled VmRSS %d MiB over %d samples",
		backlogMiB, n, memSoft, hwm>>10, maxRSS>>10, samples)
	if memSoft != "" && !strings.Contains(p.output.String(), "Go memory limit set") {
		t.Fatalf("no \"Go memory limit set\" log with resources.memory.soft %s\n%s", memSoft, p.tail())
	}
	return hwm
}

// Như trên với source PostgreSQL: kênh event của reader PG chỉ giới hạn theo số event (1.024), nên với
// row 1 MiB nó giữ tới ~1 GiB khi assembler phía sau chờ. Giờ event có trần byte (pgreader.MaxQueuedBytes).
// Đo (backlog 1.500 MiB): code cũ 3.467 MiB; chỉ bỏ cổng PG 1.588 MiB; code mới 937 MiB.
func TestMEM_E2E_PGSlowTargetKeepsMediumTxnsWithinBudget(t *testing.T) {
	const slot, pub = "strand_e2e_mem", "strand_e2e_mem_pub"
	// logical_decoding_work_mem lớn: Txn 1 MiB đi đường thường (không stream) như cấu hình mặc định của PG.
	src := startPG(t, "pgsrc", "-c", "logical_decoding_work_mem=64MB")
	dst := startPG(t, "pgdst")
	for _, n := range []*pgNode{src, dst} {
		n.exec(t, "CREATE SCHEMA app", "CREATE TABLE app.blobs (id BIGINT PRIMARY KEY, b BYTEA NOT NULL)")
	}
	src.exec(t, "CREATE PUBLICATION "+pub+" FOR TABLE app.blobs")
	var lsn string
	if err := src.DB.QueryRow("SELECT lsn::text FROM pg_create_logical_replication_slot($1, 'pgoutput', false, true)", slot).Scan(&lsn); err != nil {
		t.Fatalf("create slot: %v", err)
	}
	n := envInt("STRAND_E2E_MEM_TXNS", 1500)
	src.exec(t, fmt.Sprintf(`DO $$ BEGIN FOR i IN 1..%d LOOP
		INSERT INTO app.blobs VALUES (i, convert_to(repeat('x', 1048576), 'UTF8')); COMMIT; END LOOP; END $$`, n))

	// Target chậm: một phiên giữ khóa bảng tới khi ROLLBACK, mọi INSERT của writer chờ.
	ctx := context.Background()
	lockConn, err := dst.DB.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer lockConn.Close()
	for _, q := range []string{"BEGIN", "LOCK TABLE app.blobs IN SHARE MODE"} {
		if _, err := lockConn.ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	cfg := strandCfg{Name: "e2e-pg-mem", SourceKind: "postgres", TargetKind: "postgres",
		SourceDSN: src.DSN, TargetDSN: dst.DSN,
		SourceExtra: fmt.Sprintf(", slot: %s, publication: %s", slot, pub),
		Include:     []string{"app.blobs"}, Dir: testDir(t), Bootstrap: "start_at"}
	p := startStrand(t, cfg.write(t), "--start-at", lsn)
	rss := startRSSSampler(p.cmd.Process.Pid)
	time.Sleep(30 * time.Second)
	if _, err := lockConn.ExecContext(ctx, "ROLLBACK"); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Minute)
	for pgCount(t, dst, "SELECT count(*) FROM app.blobs") != n {
		if p.exited() || time.Now().After(deadline) {
			rss.finish(p.cmd.Process.Pid)
			t.Fatalf("target did not catch up (exited=%v)\n%s", p.exited(), p.tail())
		}
		time.Sleep(time.Second)
	}
	hwm, maxRSS, samples := rss.finish(p.cmd.Process.Pid)
	if samples == 0 || hwm <= 0 {
		t.Fatalf("no RSS measurement of strand (pid %d): %d samples, peak %d KiB; cannot check the memory budget", p.cmd.Process.Pid, samples, hwm)
	}
	if code := p.stop(t); code != 0 {
		t.Fatalf("stop: exit %d\n%s", code, p.tail())
	}
	limit := int64(envInt("STRAND_E2E_MEM_RSS_MB", 1536))
	t.Logf("PG backlog %d MiB in %d txns; strand RSS peak (VmHWM) %d MiB, max sampled VmRSS %d MiB over %d samples; limit %d MiB",
		n, n, hwm>>10, maxRSS>>10, samples, limit)
	if hwm>>10 > limit {
		t.Fatalf("strand held %d MiB with a slow target and a %d MiB backlog of 1 MiB txns from PostgreSQL (limit %d MiB)",
			hwm>>10, n, limit)
	}
}
