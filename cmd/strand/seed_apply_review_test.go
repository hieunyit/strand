package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// seed apply ran --restore-cmd (which can take hours) and only then reported a missing --target.
func TestSeedApplyChecksTargetBeforeRestore(t *testing.T) {
	dir := t.TempDir()
	manifest := filepath.Join(dir, "seed.json")
	if err := os.WriteFile(manifest, []byte(`{"version":1,"engine":"mysql","kind":"mysqldump","start_position":{"gtid_set":"3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5"}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, engine := range []string{"mysql", "pg"} {
		if engine == "pg" {
			if err := os.WriteFile(manifest, []byte(`{"version":1,"engine":"pg","kind":"pg_dump","start_position":{"lsn":"0/16B3748","slot":"s"}}`), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		marker := filepath.Join(dir, engine+".restored")
		cmd := newSeedCmd()
		cmd.SetArgs([]string{"apply", "--manifest", manifest, "--prefetch=false", "--restore-cmd", "touch " + marker})
		cmd.SilenceUsage, cmd.SilenceErrors = true, true
		err := cmd.Execute()
		if err == nil || !strings.Contains(err.Error(), "--target") {
			t.Fatalf("%s: seed apply without --target: %v", engine, err)
		}
		if _, statErr := os.Stat(marker); statErr == nil {
			t.Fatalf("%s: the restore command ran before --target was checked", engine)
		}
	}
}

// The target DSN can come from STRAND_SEED_TARGET_DSN instead of --target (Strand Web keeps DSNs off argv).
func TestSeedApplyTargetFromEnv(t *testing.T) {
	dir := t.TempDir()
	manifest := filepath.Join(dir, "seed.json")
	if err := os.WriteFile(manifest, []byte(`{"version":1,"engine":"mysql","kind":"mysqldump","start_position":{"gtid_set":"3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5"}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv(envSeedTargetDSN, "mysql://u:p@127.0.0.1:1/strand")
	cmd := newSeedCmd()
	cmd.SetArgs([]string{"apply", "--manifest", manifest, "--prefetch=false"})
	cmd.SilenceUsage, cmd.SilenceErrors = true, true
	err := cmd.Execute()
	if err == nil || strings.Contains(err.Error(), "missing --target") {
		t.Fatalf("seed apply with %s set: %v", envSeedTargetDSN, err)
	}
	if !strings.Contains(err.Error(), "127.0.0.1:1") && !strings.Contains(err.Error(), "connect") {
		t.Fatalf("seed apply did not use the target from the environment: %v", err)
	}
}
