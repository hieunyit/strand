package main

import (
	"io"
	"os"
	"strings"
	"testing"
)

// export --dry-run printed the source DSN with its password.
func TestDisplayDSNHidesPassword(t *testing.T) {
	for _, dsn := range []string{
		"root:S3cretPw@tcp(10.0.0.1:3306)/app",
		"mysql://root:S3cretPw@10.0.0.1:3306/app",
		"postgres://strand:S3cretPw@pg1:5432/app?sslmode=require",
		"S3cretPw garbage that is not a dsn",
	} {
		if got := displayDSN(dsn); strings.Contains(got, "S3cretPw") {
			t.Errorf("displayDSN(%q) = %q shows the password", dsn, got)
		}
	}
	if got := displayDSN("root:S3cretPw@tcp(10.0.0.1:3306)/app"); !strings.Contains(got, "10.0.0.1:3306") {
		t.Errorf("displayDSN lost the address: %q", got)
	}
}

func TestExportDryRunDoesNotPrintPassword(t *testing.T) {
	old := dryRun
	defer func() { dryRun = old }()
	dryRun = true
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout := os.Stdout
	os.Stdout = w
	cmd := newExportCmd()
	cmd.SetArgs([]string{"--source", "postgres://strand:S3cretPw@pg1:5432/app", "--tables", "public.t", "--out", t.TempDir()})
	runErr := cmd.Execute()
	w.Close()
	os.Stdout = stdout
	out, _ := io.ReadAll(r)
	if runErr != nil {
		t.Fatalf("export --dry-run: %v", runErr)
	}
	if strings.Contains(string(out), "S3cretPw") || !strings.Contains(string(out), "pg1:5432") {
		t.Fatalf("dry-run output: %q", out)
	}
}
