package main

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"strand/internal/testutil"
)

// runPromoteCmd runs `strand promote -c <cfg> args...` for real (not --dry-run) and returns stdout and error.
func runPromoteCmd(t *testing.T, cfgFile string, args ...string) (string, error) {
	t.Helper()
	oldCfg, oldDry := cfgPath, dryRun
	defer func() { cfgPath, dryRun = oldCfg, oldDry }()
	cfgPath, dryRun = cfgFile, false
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	oldOut := os.Stdout
	os.Stdout = w
	var buf bytes.Buffer
	done := make(chan struct{})
	go func() { _, _ = io.Copy(&buf, r); close(done) }()
	cmd := newPromoteCmd()
	cmd.SetArgs(args)
	cmd.SilenceUsage, cmd.SilenceErrors = true, true
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	err = cmd.ExecuteContext(ctx)
	os.Stdout = oldOut
	_ = w.Close()
	<-done
	return buf.String(), err
}

// A MySQL -> PostgreSQL pipeline writes database shop into target schema shop, not public. promote -c
// without --schemas used to act on public only: the serial sequence of shop.orders was never setval'd
// (the next insert after cutover collided with a replicated row) and the app role's writes in shop were
// not held. The schemas now come from the pipeline config.
func TestPromoteSchemasFollowPipelineConfig(t *testing.T) {
	dsn := testutil.NewPostgresDSN(t)
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	role := fmt.Sprintf("app_schemas_%d", os.Getpid())
	mustExecSQL(t, db,
		"DROP ROLE IF EXISTS "+role, "CREATE ROLE "+role,
		"CREATE SCHEMA shop",
		"CREATE TABLE shop.orders (id serial PRIMARY KEY, v int)",
		// Replicated rows carry their source ids: the target sequence is still at 1.
		"INSERT INTO shop.orders (id, v) SELECT g, g FROM generate_series(1, 50) g",
		"GRANT USAGE ON SCHEMA shop TO "+role,
		"GRANT SELECT, INSERT, UPDATE, DELETE ON shop.orders TO "+role,
		"GRANT USAGE, UPDATE ON SEQUENCE shop.orders_id_seq TO "+role)
	t.Cleanup(func() {
		_, _ = db.Exec("DROP OWNED BY " + role)
		_, _ = db.Exec("DROP ROLE IF EXISTS " + role)
	})

	cfgFile := filepath.Join(t.TempDir(), "shop.yaml")
	yml := `version: 1
name: shopcut
source: { kind: mysql, dsn: "root:x@tcp(127.0.0.1:1)/" }
target: { kind: postgres, dsn_env: SHOPCUT_TARGET_DSN }
tables: { include: ["shop.*"] }
`
	if err := os.WriteFile(cfgFile, []byte(yml), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("SHOPCUT_TARGET_DSN", dsn)
	t.Setenv(envPromoteTargetDSN, dsn)
	out, err := runPromoteCmd(t, cfgFile, "--engine=pg", "--source-fenced-externally", "--app-role="+role)
	if err != nil {
		t.Fatalf("promote: %v\n%s", err, out)
	}
	var next int64
	if err := db.QueryRow("SELECT nextval('shop.orders_id_seq')").Scan(&next); err != nil {
		t.Fatal(err)
	}
	if next <= 50 {
		t.Fatalf("shop.orders_id_seq after promote: nextval = %d, want > 50 (schema shop not promoted)", next)
	}
}
