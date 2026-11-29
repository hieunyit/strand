package validate

import (
	"testing"

	"strand/internal/model"
)

// A keyless source table (no PK, no UNIQUE) replicated with tables.keyless: full_row to a MySQL target with
// sql_generate_invisible_primary_key=ON gets the target-only `my_row_id` key. The resume check only accepted
// that key when the source had a UNIQUE key, so every restart of such a pipeline stopped with missing_pk.
func TestTargetOnlyGIPKAcceptedForKeylessSource(t *testing.T) {
	id := model.TableID{Schema: "app", Table: "keyless"}
	src := &TableConstraints{Table: id, Engine: model.EngineMySQL, Columns: map[string]ColumnDescriptor{"k": {}, "v": {}}}
	dst := &TableConstraints{Table: id, Engine: model.EngineMySQL, Columns: map[string]ColumnDescriptor{"k": {}, "v": {}, "my_row_id": {}},
		PrimaryKey: &UniqueConstraint{Name: "PRIMARY", Columns: []string{"my_row_id"}}}
	if !targetOnlyGIPKCandidate(src, dst, ConstraintCheckOptions{}) {
		t.Fatal("target-only my_row_id on a keyless source table is not accepted")
	}
	// A source column that maps to my_row_id: the key is not target-only.
	src.Columns["my_row_id"] = ColumnDescriptor{}
	if targetOnlyGIPKCandidate(src, dst, ConstraintCheckOptions{}) {
		t.Fatal("my_row_id that exists on the source must not be treated as target-only")
	}
}
