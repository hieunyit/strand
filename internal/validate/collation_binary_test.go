package validate

import (
	"context"
	"strings"
	"testing"

	"strand/internal/model"
)

// A MySQL 5.7 source keeps latin1 unique keys (latin1_swedish_ci) while the DBA creates the MySQL 8 target in
// utf8mb4. Only the exact source collation was accepted, so a binary target collation, which can never merge
// two distinct source values, was refused too, and the remediation only offered dropping the constraint.
func TestTargetBinaryCollationKeepsUniqueKey(t *testing.T) {
	table := model.TableID{Schema: "app", Table: "accounts"}
	check := func(srcColl, dstColl string) error {
		mk := func(coll string) ([]ColumnDescriptor, []UniqueConstraint) {
			return []ColumnDescriptor{{Name: "id"}, {Name: "code", Collation: coll}},
				[]UniqueConstraint{{Name: "PRIMARY", IsPrimary: true, Columns: []string{"id"}}, {Name: "uk_code", Columns: []string{"code"}}}
		}
		sc, si := mk(srcColl)
		dc, di := mk(dstColl)
		src := buildMockMySQLDB(true, sc, si)
		defer src.Close()
		dst := buildMockMySQLDB(true, dc, di)
		defer dst.Close()
		return CheckTableConstraintCompatibility(context.Background(), src, model.EngineMySQL, dst, model.EngineMySQL, table, table, ConstraintCheckOptions{})
	}
	for _, tc := range []struct {
		src, dst string
		ok       bool
	}{
		{"latin1_swedish_ci", "utf8mb4_0900_ai_ci", false}, // accent-insensitive target can merge 'a' and 'å'
		{"latin1_swedish_ci", "utf8mb4_0900_bin", true},
		{"latin1_swedish_ci", "binary", true},
		{"latin1_swedish_ci", "utf8mb4_bin", true},   // both PAD SPACE
		{"utf8mb4_0900_ai_ci", "utf8mb4_bin", false}, // NO PAD source: 'a' and 'a ' are distinct, PAD SPACE target merges them
		{"utf8mb4_0900_ai_ci", "utf8mb4_0900_bin", true},
		{"utf8mb4_bin", "utf8mb4_general_ci", false}, // looser target
		{"latin1_swedish_ci", "latin1_swedish_ci", true},
	} {
		err := check(tc.src, tc.dst)
		if tc.ok && err != nil {
			t.Errorf("source %s, target %s: refused: %v", tc.src, tc.dst, err)
		}
		if !tc.ok && err == nil {
			t.Errorf("source %s, target %s: accepted, want refused", tc.src, tc.dst)
		}
	}
	err := check("latin1_swedish_ci", "utf8mb4_0900_ai_ci")
	if err == nil || !strings.Contains(err.Error(), "source collation, or a binary collation") || !strings.Contains(err.Error(), "create_schema: auto") {
		t.Fatalf("remediation does not offer the source or a binary collation: %v", err)
	}
}
