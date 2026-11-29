package schemagen

import "testing"

// A keyless source table whose MySQL target has the generated invisible primary key: an additive DDL on the
// source was planned as "drop column my_row_id; primary key changes (my_row_id -> none)" and stopped as
// destructive. The target-only key is not part of the diff.
func TestDiffIgnoresTargetOnlyInvisiblePrimaryKey(t *testing.T) {
	src := TableDef{Columns: []ColumnDef{{Name: "k", Type: "varchar(20)", Nullable: true}, {Name: "v", Type: "varchar(20)", Nullable: true},
		{Name: "w", Type: "int", Nullable: true, Def: "`w` int DEFAULT NULL"}}}
	dst := TableDef{Columns: []ColumnDef{{Name: "my_row_id", Type: "bigint unsigned", Unsupported: "AUTO_INCREMENT column requires manual mapping"},
		{Name: "k", Type: "varchar(20)", Nullable: true}, {Name: "v", Type: "varchar(20)", Nullable: true}}, PK: "my_row_id", GIPK: true}
	ev := Diff(src, withoutTargetGIPK(src, dst), DiffOptions{})
	if len(ev.Changes) != 1 || ev.Changes[0].Kind != AddColumn {
		t.Fatalf("changes = %+v, want only add column w", ev.Changes)
	}
	// The source has a primary key: the target's my_row_id is a real primary key difference.
	keyed := src
	keyed.PK = "k"
	if got := withoutTargetGIPK(keyed, dst); got.PK != "my_row_id" || len(got.Columns) != 3 {
		t.Fatalf("source with a primary key: target key stripped: %+v", got)
	}
}
