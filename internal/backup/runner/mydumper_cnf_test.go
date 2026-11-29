package runner

import (
	"slices"
	"strings"
	"testing"

	"strand/internal/backup"
)

// The mydumper option file wrote the password unquoted: '#' started a comment (truncating it) and a
// newline let the rest of the password add options, e.g. host=. Checked with my_print_defaults of
// MySQL 8.4: the quoted form reads back the exact password and nothing else.
func TestMydumperOptionFileQuotesPassword(t *testing.T) {
	const pw = "a#b c\"d\\e'f\nhost=evil "
	inv := MydumperInvocation(func(string) string { return pw }, backup.ConnSpec{Host: "db1", User: "u", PasswordEnv: "PW"})
	lines := strings.Split(strings.TrimSuffix(inv.Files["client.cnf"], "\n"), "\n")
	if len(lines) != 2 || lines[0] != "[client]" || !strings.HasPrefix(lines[1], "password=\"") {
		t.Fatalf("client.cnf = %q", inv.Files["client.cnf"])
	}
	if got := mysqlOptionUnquote(strings.TrimPrefix(lines[1], "password=")); got != pw {
		t.Fatalf("password reads back as %q", got)
	}
	if !slices.Contains(secretsOf(inv), pw) {
		t.Fatal("the password is not redacted from tool output")
	}
}
