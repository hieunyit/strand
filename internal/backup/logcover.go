package backup

import (
	"strconv"
	"strings"
)

// LogCoversBase reports whether log segment l contains the base backup's recovery
// position: the first segment a point-in-time restore from base replays.
func LogCoversBase(l, base Record) bool {
	switch l.Method {
	case MethodWAL:
		start, ok1 := parseLSN(l.Position.LSN)
		end, ok2 := parseLSN(l.EndPosition.LSN)
		at, ok3 := parseLSN(base.EndPosition.LSN)
		return ok1 && ok2 && ok3 && start <= at && at < end
	case MethodOplog:
		from, ok1 := parseOplogTS(l.Position.OplogTS)
		to, ok2 := parseOplogTS(l.EndPosition.OplogTS)
		at, ok3 := parseOplogTS(base.EndPosition.OplogTS)
		return ok1 && ok2 && ok3 && from <= at && at < to
	case MethodBinlog:
		pos := base.Position
		return pos.BinlogFile != "" && pos.BinlogPos >= 4 &&
			l.Position.BinlogFile == pos.BinlogFile && l.EndPosition.BinlogFile == pos.BinlogFile &&
			l.Position.BinlogPos >= 4 && l.Position.BinlogPos <= pos.BinlogPos &&
			l.EndPosition.BinlogPos > pos.BinlogPos
	}
	return false
}

// parseLSN parses a PostgreSQL LSN "X/Y".
func parseLSN(s string) (uint64, bool) {
	hi, lo, ok := strings.Cut(s, "/")
	a, err1 := strconv.ParseUint(hi, 16, 32)
	b, err2 := strconv.ParseUint(lo, 16, 32)
	return a<<32 | b, ok && err1 == nil && err2 == nil
}

// parseOplogTS parses a MongoDB oplog timestamp "T.I" into a comparable value.
func parseOplogTS(s string) (uint64, bool) {
	a, b, ok := strings.Cut(s, ".")
	t, err1 := strconv.ParseUint(a, 10, 32)
	i, err2 := strconv.ParseUint(b, 10, 32)
	return t<<32 | i, ok && err1 == nil && err2 == nil
}
