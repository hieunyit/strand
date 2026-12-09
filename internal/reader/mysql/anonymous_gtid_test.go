package mysql

import (
	"strings"
	"testing"

	"github.com/go-mysql-org/go-mysql/replication"

	"strand/internal/reader"
)

// A source switched from gtid_mode=ON to ON_PERMISSIVE while the pipeline runs writes transactions without a
// GTID (ANONYMOUS_GTID_EVENT). The GTID reader ignored that event, so the anonymous transaction took the
// previous transaction's GTID: skipped as already applied, or recorded under the wrong identity. It now
// stops the stream.
func TestGTIDModeStopsAtAnonymousTransaction(t *testing.T) {
	r := n03Reader(t)
	st := &streamState{tableMap: make(map[uint64]*replication.TableMapEvent)} // GTID mode
	var got []reader.Event
	emit := func(e reader.Event) bool { got = append(got, e); return true }
	ok := r.handleEvent(st, n03Ev(replication.ANONYMOUS_GTID_EVENT, 220, 60, &replication.GTIDEvent{}), emit)
	if ok {
		t.Fatalf("stream went on after an anonymous transaction: %+v", got)
	}
	if len(got) == 0 || got[len(got)-1].Type != reader.EventError || !strings.Contains(got[len(got)-1].Err.Error(), "without a GTID") {
		t.Fatalf("events = %+v", got)
	}
}
