package web

import (
	"testing"

	"strand/internal/web/store"
)

// An operator's draft connection test used to open SSH tunnels with an administrator's
// saved profile, a saved connection's tunnel or any key file on the host, to a host and
// port of the operator's choice (review P1). Draft tests that use a tunnel need an
// administrator; operators can still test saved connections as stored.
func TestConnTestDraftTunnelNeedsAdmin(t *testing.T) {
	e := newCPEnv(t)
	admin := e.admin()
	id := connID(t, admin.must("POST", "/api/v1/backup-connections", storedConn("prod"), 201))
	oper := e.roleClient(store.RoleOperator)
	kh := createTestKnownHosts(t)
	for name, body := range map[string]map[string]any{
		"saved profile": {"engine": "mysql", "host": "10.0.0.5", "port": 6379, "user": "x", "secret_mode": "stored",
			"ssh_tunnel": map[string]any{"profile": "admin-bastion"}},
		"inline key file": {"engine": "mysql", "host": "10.0.0.5", "port": 6379, "user": "x", "secret_mode": "stored",
			"ssh_tunnel": map[string]any{"host": "127.0.0.1", "port": 1, "user": "ops", "identity_ref": "/home/strand/.ssh/id_ed25519", "known_hosts_ref": kh}},
		"keep a saved connection's tunnel": {"id": id, "keep_ssh_tunnel": true, "engine": "mysql", "host": "10.0.0.5", "port": 6379, "user": "x", "secret_mode": "stored"},
	} {
		if code, out := oper.do("POST", "/api/v1/backup-connections/test", body); code != 403 {
			t.Errorf("operator draft test with %s: %d, want 403: %s", name, code, out)
		}
	}
	// Without a tunnel the operator's draft test still runs, and so does a saved one.
	if code, out := oper.do("POST", "/api/v1/backup-connections/test", map[string]any{"engine": "mysql", "host": "h", "secret_mode": "stored"}); code != 200 {
		t.Errorf("operator draft test without a tunnel: %d: %s", code, out)
	}
	if code, out := oper.do("POST", "/api/v1/backup-connections/"+id+"/test", nil); code != 200 {
		t.Errorf("operator test of a saved connection: %d: %s", code, out)
	}
}
