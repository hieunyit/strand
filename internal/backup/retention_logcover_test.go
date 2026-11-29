package backup

import (
	"testing"
	"time"
)

// Review P2: retention kept logs whose end time was not before the oldest kept base's
// start time. The base's start is on the Strand host's clock (with fractions), a binlog's
// end on the server's (whole seconds), so the segment holding the base's recovery
// position could expire and the base lost point-in-time recovery.
func TestRetentionKeepsTheLogThatCoversTheOldestKeptBase(t *testing.T) {
	now := time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)
	tp := func(t time.Time) *time.Time { return &t }
	s1 := time.Date(2026, 11, 20, 10, 0, 0, 400e6, time.UTC) // job start, Strand clock
	base1 := Record{ID: "b1", Status: StatusComplete, Kind: KindFull, CreatedAt: s1.Add(time.Minute), StartTime: tp(s1),
		Position: Position{BinlogFile: "bin.000007", BinlogPos: 900}}
	base2 := Record{ID: "b2", Status: StatusComplete, Kind: KindFull, CreatedAt: s1.Add(24 * time.Hour), StartTime: tp(s1.Add(24 * time.Hour))}
	// bin.000006 ends before base1's position: not needed.
	log6 := Record{ID: "l6", Status: StatusComplete, Kind: KindLog, Method: MethodBinlog, CreatedAt: s1.Add(-time.Hour),
		EndTime:  tp(s1.Add(-time.Hour)),
		Position: Position{BinlogFile: "bin.000006", BinlogPos: 4}, EndPosition: Position{BinlogFile: "bin.000006", BinlogPos: 5000}}
	// bin.000007 holds base1's position and rotated in the same (server) second.
	log7 := Record{ID: "l7", Status: StatusComplete, Kind: KindLog, Method: MethodBinlog, CreatedAt: s1.Add(3 * time.Second),
		StartTime: tp(s1.Add(-time.Hour)), EndTime: tp(time.Date(2026, 11, 20, 10, 0, 0, 0, time.UTC)),
		Position: Position{BinlogFile: "bin.000007", BinlogPos: 4}, EndPosition: Position{BinlogFile: "bin.000007", BinlogPos: 1200}}
	log8 := Record{ID: "l8", Status: StatusComplete, Kind: KindLog, Method: MethodBinlog, CreatedAt: s1.Add(time.Hour), EndTime: tp(s1.Add(time.Hour)),
		Position: Position{BinlogFile: "bin.000008", BinlogPos: 4}, EndPosition: Position{BinlogFile: "bin.000008", BinlogPos: 700}}
	keep := map[string]bool{}
	for _, d := range PlanRetention([]Record{base1, base2, log6, log7, log8}, RetentionPolicy{KeepLast: 2}, now) {
		keep[d.ID] = d.Keep
	}
	if !keep["b1"] || !keep["b2"] {
		t.Fatalf("both bases should be kept: %v", keep)
	}
	if !keep["l7"] {
		t.Fatalf("bin.000007, which holds kept base b1's recovery position, would be expired: %v", keep)
	}
	if !keep["l8"] || keep["l6"] {
		t.Fatalf("logs after the covering segment kept, older ones expire: %v", keep)
	}
}
