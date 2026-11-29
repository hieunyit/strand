package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// With -c pointing at a file that cannot be read, admin commands (pause, throttle, checkpoint rewind...)
// silently used /run/strand/default.sock and so could act on another pipeline.
func TestAdminSocketFromUnreadableConfigIsAnError(t *testing.T) {
	oldCfg, oldSock := cfgPath, adminSocketPath
	defer func() { cfgPath, adminSocketPath = oldCfg, oldSock }()
	adminSocketPath = ""
	cfgPath = filepath.Join(t.TempDir(), "missing.yaml")
	sock, err := resolveAdminSocket()
	if err == nil || !strings.Contains(err.Error(), cfgPath) {
		t.Fatalf("socket %q, err %v: want an error naming %s", sock, err, cfgPath)
	}

	cfgPath = filepath.Join(t.TempDir(), "p.yaml")
	yml := "version: 1\nname: p\nsource: { kind: mysql, dsn: \"root:x@tcp(127.0.0.1:3306)/\" }\ntarget: { kind: mysql, dsn: \"root:x@tcp(127.0.0.1:3307)/strand\" }\ntables: { include: [\"app.*\"] }\nobservability: { admin_socket: /run/strand/p.sock }\n"
	if err := os.WriteFile(cfgPath, []byte(yml), 0o600); err != nil {
		t.Fatal(err)
	}
	if sock, err := resolveAdminSocket(); err != nil || sock != "/run/strand/p.sock" {
		t.Fatalf("socket %q, err %v", sock, err)
	}
}
