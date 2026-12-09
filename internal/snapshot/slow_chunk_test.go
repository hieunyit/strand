package snapshot_test

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"strand/internal/checkpoint"
	"strand/internal/model"
	"strand/internal/snapshot"
)

// slowSource bọc SourceQuerier thật: mỗi row mà SELECT của chunk quét tốn perRow giây ở chính MySQL
// (SLEEP trong WHERE) — giả lập source chậm / bảng row to như django_session ở production.
type slowSource struct {
	snapshot.SourceQuerier
	perRow string
	mu     sync.Mutex
	limits int // số SELECT chunk có LIMIT
}

func (s *slowSource) OpenChunkConn(ctx context.Context) (snapshot.ChunkConn, error) {
	c, err := s.SourceQuerier.OpenChunkConn(ctx)
	if err != nil {
		return nil, err
	}
	return &slowConn{ChunkConn: c, s: s}, nil
}

type slowConn struct {
	snapshot.ChunkConn
	s *slowSource
}

func (c *slowConn) QueryChunk(ctx context.Context, query string, args []any, columnNames []string, pkIdxs []int, table model.TableID, maxBytes int64) ([]*model.RowChange, int64, error) {
	if strings.Contains(query, " LIMIT ") {
		c.s.mu.Lock()
		c.s.limits++
		c.s.mu.Unlock()
	}
	query = strings.Replace(query, " WHERE ", " WHERE SLEEP("+c.s.perRow+") = 0 AND ", 1)
	return c.ChunkConn.QueryChunk(ctx, query, args, columnNames, pkIdxs, table, maxBytes)
}

// Regression (production: "snapshot fptai_v3.statistics_bot: adaptive read failed for chunk [0, 0]: chunk
// read query failed (chunk [0, 0]): context deadline exceeded"): bảng PK chuỗi (django_session.session_key)
// có SELECT chunk chậm hơn timeout. Chunk khóa tổng quát không chia đôi được nên lần hết giờ đầu tiên làm
// hỏng cả pipeline. Phải: đọc lại với ít row hơn (LIMIT), hết snapshot, target giống hệt source, không mất
// và không trùng row.
func TestGPK_SlowChunkReadDegradesInsteadOfFailing(t *testing.T) {
	srcDSN, dstDSN := getMySQLDSNs(t)
	src, _ := sql.Open("mysql", srcDSN)
	dst, _ := sql.Open("mysql", dstDSN)
	defer src.Close()
	defer dst.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	ddl := "(session_key VARCHAR(40) CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci NOT NULL PRIMARY KEY, session_data LONGTEXT NOT NULL, expire_date DATETIME(6) NOT NULL)"
	for _, db := range []*sql.DB{src, dst} {
		db.Exec("DROP TABLE IF EXISTS gpk_slow_session")
		if _, err := db.Exec("CREATE TABLE gpk_slow_session " + ddl); err != nil {
			t.Fatal(err)
		}
	}
	const n = 300
	for i := 0; i < n; i++ {
		if _, err := src.Exec("INSERT INTO gpk_slow_session VALUES (?, ?, '2026-12-09 10:00:00')",
			fmt.Sprintf("Sess%03dkey%x", (i*37)%n, i), strings.Repeat("d", 200+i)); err != nil {
			t.Fatal(err)
		}
	}
	var schema, dschema string
	_ = src.QueryRow("SELECT DATABASE()").Scan(&schema)
	_ = dst.QueryRow("SELECT DATABASE()").Scan(&dschema)
	table := model.TableID{Schema: schema, Table: "gpk_slow_session"}
	codec := mysqlCodec(t, src, "gpk_slow_session", []string{"session_key"})

	// 200 row/chunk × 10 ms/row = 2 s > timeout 1 s: chunk đầu luôn hết giờ ở kích thước ban đầu.
	s := snapshot.NewMySQLSnapshotter(snapshot.ChunkOptions{DefaultChunkRows: 200, Timeout: time.Second, MinChunkRows: 1, MaxChunkBytes: 1 << 30})
	s.TargetName = func(model.TableID) model.TableID { return model.TableID{Schema: dschema, Table: "gpk_slow_session"} }
	slow := &slowSource{SourceQuerier: snapshot.NewSQLSourceQuerierForTest(src), perRow: "0.01"}
	s.Source = slow
	var labels []string
	s.OnChunk = func(d snapshot.ChunkDiagnostic) { labels = append(labels, fmt.Sprintf("%+v", d)) }
	noWait := func(context.Context, checkpoint.AppliedSet) error { return nil }
	if err := s.SnapshotAddKeys(ctx, src, dst, table, codec, []string{"session_key", "session_data", "expire_date"}, noWait); err != nil {
		t.Fatalf("snapshot with slow chunk reads failed: %v", err)
	}
	q := "SELECT session_key, CONCAT(LENGTH(session_data), ':', MD5(session_data)), expire_date FROM gpk_slow_session"
	if a, b := dumpRows(t, src, q), dumpRows(t, dst, q); a != b {
		t.Fatalf("target differs from source after degraded snapshot\nsrc:\n%s\ndst:\n%s", a, b)
	}
	var cnt int
	if err := dst.QueryRow("SELECT COUNT(*) FROM gpk_slow_session").Scan(&cnt); err != nil || cnt != n {
		t.Fatalf("target rows = %d (%v), want %d", cnt, err, n)
	}
	if s.Chunker.SplitCount() == 0 || slow.limits == 0 {
		t.Fatalf("expected timed-out reads to be retried with a row limit (splits %d, limited selects %d)", s.Chunker.SplitCount(), slow.limits)
	}
	for _, l := range labels {
		if strings.Contains(l, "Sess") {
			t.Fatalf("chunk diagnostic leaks raw string key values: %s", l)
		}
	}
	t.Logf("splits %d, limited selects %d, chunks %d", s.Chunker.SplitCount(), slow.limits, len(labels))
}
