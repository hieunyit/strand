package promote_test

import (
	"context"
	"reflect"
	"testing"

	"strand/internal/promote"
)

// The target schemas of a pipeline: literal and glob include schemas, rename targets, tables added at
// runtime, minus schemas excluded entirely; names absent from the target are reported, not returned.
func TestPipelineTargetSchemas(t *testing.T) {
	db, _ := newTestDB(t, targetPG(t))
	mustExec(t, db, "CREATE SCHEMA shop")
	mustExec(t, db, "CREATE SCHEMA billing_eu")
	mustExec(t, db, "CREATE SCHEMA billing_us")
	mustExec(t, db, "CREATE SCHEMA archive")
	mustExec(t, db, "CREATE SCHEMA reports")
	mustExec(t, db, "CREATE SCHEMA extra")
	mustExec(t, db, "CREATE TABLE _strand_added_table (pipeline_id text, table_name text, PRIMARY KEY (pipeline_id, table_name))")
	mustExec(t, db, "INSERT INTO _strand_added_table VALUES ('p1', 'extra.t'), ('other', 'nope.t')")
	ctx := context.Background()

	got, missing, err := promote.PipelineTargetSchemas(ctx, db, "p1",
		[]string{"shop.*", "billing_*.*", "archive.*", "ghost.*"},
		[]string{"archive.*"},
		map[string]string{"shop.legacy": "reports.legacy"})
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"billing_eu", "billing_us", "extra", "reports", "shop"}; !reflect.DeepEqual(got, want) {
		t.Errorf("schemas = %v, want %v", got, want)
	}
	if want := []string{"ghost"}; !reflect.DeepEqual(missing, want) {
		t.Errorf("missing = %v, want %v", missing, want)
	}

	// Nothing derivable: the caller falls back to public.
	got, _, err = promote.PipelineTargetSchemas(ctx, db, "none", []string{"ghost.*"}, nil, nil)
	if err != nil || len(got) != 0 {
		t.Errorf("underivable: %v, %v", got, err)
	}
}
