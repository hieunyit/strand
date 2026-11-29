package mysql

import (
	"testing"

	gomysql "github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"

	"strand/internal/exitcode"
	"strand/internal/reader"
)

// A row value in a character set the binlog reader cannot decode used to stop the reader with an
// unclassified error: exit 1, which systemd restarts, only to read the same event again forever.
func TestUndecodableCharsetStopsWithClassifiedExit(t *testing.T) {
	r := n03Reader(t)
	r.cfg.CollationCharsets = map[uint64]string{}
	tm := n03TableMap()
	tm.ColumnCount = 2
	tm.ColumnType = []byte{gomysql.MYSQL_TYPE_LONG, gomysql.MYSQL_TYPE_VARCHAR}
	st := &streamState{
		tableMap: map[uint64]*replication.TableMapEvent{42: tm},
		info: map[uint64]*TableInfo{42: {Columns: []ColumnInfo{
			{Name: "id", DataType: "int"}, {Name: "note", DataType: "varchar", Charset: "sjis"},
		}, PK: []string{"id"}}},
	}
	var got []reader.Event
	ok := r.handleEvent(st, n03Ev(replication.WRITE_ROWS_EVENTv2, 1, 1,
		&replication.RowsEvent{TableID: 42, Rows: [][]any{{int64(1), "\x82\xa0"}}}),
		func(e reader.Event) bool { got = append(got, e); return true })
	if ok {
		t.Fatalf("an sjis value with non-ASCII bytes was accepted: %+v", got)
	}
	if len(got) != 1 || got[0].Type != reader.EventError {
		t.Fatalf("want one error event, got %+v", got)
	}
	if code := exitcode.GetExitCode(got[0].Err); code != exitcode.Rejected {
		t.Fatalf("exit code %d for %v, want %d (rejected): exit 1 makes systemd restart into the same event forever", code, got[0].Err, exitcode.Rejected)
	}
}
