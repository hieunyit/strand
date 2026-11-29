package backup

import (
	"strings"
	"testing"
)

// A test restore of a mysqldump job with several databases (or all of them) cannot be restored under one
// scratch name: it always failed and marked a good backup as failed. Jobs now refuse it and a policy that
// asks for it turns it off with a warning.
func TestTestRestoreNeedsOneMySQLDatabase(t *testing.T) {
	j := mysqlJob("a", "b")
	j.TestRestore = true
	j.Scratch = ConnSpec{Host: "scratch"}
	if err := ValidateJob(j); err == nil || !strings.Contains(err.Error(), "exactly one database") {
		t.Fatalf("multi-database test restore accepted: %v", err)
	}
	j.Conn.Databases = []string{"a"}
	if err := TestRestoreSupported(j); err != nil {
		t.Fatalf("one database: %v", err)
	}
	gold := BuiltinPolicies()[0]
	multi := mysqlJob("a", "b")
	multi.Scratch = ConnSpec{Host: "scratch"}
	got, warn := ApplyPolicy(multi, gold)
	if got.TestRestore || !strings.Contains(strings.Join(warn, " "), "test-restore") {
		t.Fatalf("policy kept test restore on a multi-database job: %+v %v", got.JobOptions.TestRestore, warn)
	}
}
