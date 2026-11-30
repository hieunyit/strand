package runner

import (
	"strings"
	"testing"

	"strand/internal/backup"
)

// "All databases": mysqldump names the application databases with --databases (CREATE DATABASE kept, even
// for one). mydumper gets one comma-delimited list.
func TestAllDatabasesInvocations(t *testing.T) {
	c := backup.ConnSpec{Host: "h", User: "u"}
	inv := MySQLDumpAllInvocation(func(string) string { return "" }, "mysqldump", c, MySQLDumpFlavor{Major: 8, Minor: 4}, []string{"shop"})
	if got := strings.Join(inv.Args[len(inv.Args)-3:], " "); got != "--databases -- shop" {
		t.Errorf("mysqldump all, one database: %v", inv.Args)
	}
	if strings.Contains(strings.Join(inv.Args, " "), "--all-databases") {
		t.Errorf("mysqldump all still dumps every database: %v", inv.Args)
	}
	// mydumper: one comma-delimited --database (a repeated --database kept only the last database).
	inv = MydumperInvocation(func(string) string { return "" }, backup.ConnSpec{Host: "h", Databases: []string{"shop", "crm"}})
	n := 0
	for _, a := range inv.Args {
		if strings.HasPrefix(a, "--database") {
			n++
			if a != "--database=shop,crm" {
				t.Errorf("mydumper databases: %q", a)
			}
		}
	}
	if n != 1 {
		t.Errorf("mydumper: %d --database flags: %v", n, inv.Args)
	}
}
