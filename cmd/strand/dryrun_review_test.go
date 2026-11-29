package main

import (
	"net"
	"path/filepath"
	"testing"
	"time"

	"github.com/spf13/cobra"
)

// The global --dry-run was ignored by pause, resume, throttle set and checkpoint rewind: they sent the
// command to the running pipeline. With --dry-run nothing may reach the admin socket.
func TestDryRunSendsNothingToAdminSocket(t *testing.T) {
	sock := filepath.Join(t.TempDir(), "a.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	got := make(chan struct{}, 8)
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			got <- struct{}{}
			c.Close()
		}
	}()
	oldDry, oldSock, oldCfg := dryRun, adminSocketPath, cfgPath
	defer func() { dryRun, adminSocketPath, cfgPath = oldDry, oldSock, oldCfg }()
	dryRun, cfgPath = true, ""
	for _, tc := range []struct {
		name string
		cmd  *cobra.Command
		args []string
	}{
		{"pause", newPauseCmd(), nil},
		{"resume", newResumeCmd(), nil},
		{"throttle set", newThrottleCmd(), []string{"set", "--source-iops", "100"}},
		{"checkpoint rewind", newCheckpointCmd(), []string{"rewind", "--to", "3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5"}},
		{"mongodb repair", newMongoDBCmd(), []string{"repair", "--collection", "app.c"}},
	} {
		name, cmd := tc.name, tc.cmd
		cmd.SetArgs(append(tc.args, "--socket", sock))
		_ = cmd.Execute()
		select {
		case <-got:
			t.Errorf("%s --dry-run connected to the admin socket", name)
		case <-time.After(100 * time.Millisecond):
		}
	}
}
