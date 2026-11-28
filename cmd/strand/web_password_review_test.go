package main

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	"strand/internal/testutil"
	"strand/internal/web"
	"strand/internal/web/store"
)

// Review enterprise (P2): reset-password bỏ qua lỗi thu hồi phiên rồi vẫn in "all sessions were signed out".
// Thu hồi phiên lỗi (trigger từ chối DELETE trên sessions) thì lệnh phải lỗi.
func TestWebUserResetPasswordFailsWhenSessionsAreNotSignedOut(t *testing.T) {
	dsn := testutil.NewPostgresDSN(t)
	old := cfgPath
	defer func() { cfgPath = old }()
	cfgPath = ""
	t.Setenv(web.EnvDatabaseDSN, dsn)
	ctx := context.Background()
	st, err := store.Open(ctx, dsn, store.OpenOptions{MaxWait: 10 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	if _, err := st.CreateUser(ctx, store.User{Username: "alice", DisplayName: "Alice", PasswordHash: "x", Role: store.RoleViewer}); err != nil {
		t.Fatal(err)
	}
	pg := st
	for _, q := range []string{
		`CREATE FUNCTION refuse_delete() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'injected: sessions cannot be deleted'; END $$`,
		`CREATE TRIGGER refuse_delete BEFORE DELETE ON sessions FOR EACH STATEMENT EXECUTE FUNCTION refuse_delete()`,
	} {
		if _, err := pg.DB().ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	cmd := newWebUserResetPasswordCmd()
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SetArgs([]string{"alice", "--generate-password"})
	err = cmd.ExecuteContext(ctx)
	if err == nil || !strings.Contains(err.Error(), "signing out") {
		t.Fatalf("reset-password with a failing session purge: err %v, output %q", err, out.String())
	}
	if strings.Contains(out.String(), "all sessions were signed out") {
		t.Fatalf("reported the sessions as signed out: %q", out.String())
	}
}
