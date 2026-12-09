package objects

import (
	"strings"
	"testing"

	"strand/internal/testutil"
)

// A failed CREATE USER used to put the first 120 characters of the statement in the error, which reaches the
// job log viewers can read: the account's password hash went with it. The server's own message can quote
// the statement too (a syntax error), so authentication strings are redacted.
func TestRedactAuthHidesPasswordHashes(t *testing.T) {
	hash := "*6BB4837EB74329105EE4568DDA7DC67ED2CA2AD9"
	for _, in := range []string{
		"CREATE USER 'app'@'%' IDENTIFIED WITH mysql_native_password AS '" + hash + "'",
		"Error 1064 (42000): You have an error in your SQL syntax; check the manual near 'AS '" + hash + "' REQUIRE NONE' at line 1",
		"ALTER USER 'app'@'%' IDENTIFIED BY 'plain-secret'",
		"SET PASSWORD FOR 'app'@'%' = PASSWORD('plain-secret')",
	} {
		out := redactAuth(in)
		if strings.Contains(out, hash) || strings.Contains(out, "plain-secret") {
			t.Errorf("redactAuth(%q) = %q", in, out)
		}
	}
	if got := stmtVerb("CREATE USER IF NOT EXISTS 'app'@'%' IDENTIFIED WITH x AS '" + hash + "'"); got != "CREATE USER" {
		t.Errorf("stmtVerb = %q", got)
	}
}

// On MySQL 8.4 mysql_native_password is off by default, so copying an account that uses it fails: the
// error, which goes to the job log, must not carry the account's hash.
func TestFailedCreateUserErrorHasNoHash(t *testing.T) {
	db := testutil.LegacyMySQL(t, "mysql:8.4")
	hash := "*6BB4837EB74329105EE4568DDA7DC67ED2CA2AD9"
	res := applyUser(t.Context(), db, UserItem{Account: "'app'@'%'",
		Stmts: []string{"CREATE USER IF NOT EXISTS 'app'@'%' IDENTIFIED WITH mysql_native_password AS '" + hash + "'"}}, false)
	if res.Action != ActFailed || res.Err == nil {
		t.Fatalf("create user with a disabled plugin = %+v", res)
	}
	if strings.Contains(res.Err.Error(), hash) || strings.Contains(res.Err.Error(), "6BB4837EB743") {
		t.Fatalf("error carries the password hash: %v", res.Err)
	}
}
