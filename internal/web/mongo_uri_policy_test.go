package web

import (
	"strings"
	"testing"

	"strand/internal/web/store"
)

// A connection test used to hand a MongoDB URI typed by an operator to the driver unchanged, so
// authMechanism=MONGODB-OIDC/AWS (with authMechanismProperties) made the server read its own cloud identity
// token and present it to the host the URI named. Every Web path that accepts a MongoDB URI refuses those
// options with a 400 before any connection is attempted.
func TestWebMongoURIRefusesServerCredentials(t *testing.T) {
	e := newCPEnv(t)
	oper := e.roleClient(store.RoleOperator)
	admin := e.admin()
	bad := []string{
		"mongodb://attacker:27017/?authMechanism=MONGODB-OIDC&authMechanismProperties=ENVIRONMENT:k8s",
		"mongodb://attacker:27017/?authmechanism=MONGODB-OIDC&AUTHMECHANISMPROPERTIES=ENVIRONMENT:azure,TOKEN_RESOURCE:api://x",
		"mongodb://attacker:27017/?authMechanism=MONGODB-AWS",
		"mongodb://attacker:27017/?tlsCertificateKeyFile=/etc/strand/client.pem",
		"mongodb://attacker:27017/?proxyHost=evil&proxyPort=1080",
	}
	for _, uri := range bad {
		for name, c := range map[string]*apiClient{"operator": oper, "admin": admin} {
			code, out := c.do("POST", "/api/v1/backup-connections/test", map[string]any{"engine": "mongodb", "host": "db1", "secret_mode": "stored", "uri": uri})
			if code != 400 || !strings.Contains(out, "option not allowed") {
				t.Errorf("%s backup-connections/test %q: %d %s, want 400", name, uri, code, out)
			}
			code, out = c.do("POST", "/api/v1/pipeline-connections/test", map[string]any{"role": "source", "engine": "mongodb", "uri": uri})
			if code != 400 || !strings.Contains(out, "option not allowed") {
				t.Errorf("%s pipeline-connections/test %q: %d %s, want 400", name, uri, code, out)
			}
			if strings.Contains(out, "attacker") {
				t.Errorf("the URI is echoed in the error: %s", out)
			}
		}
		if code, out := admin.do("POST", "/api/v1/backup-connections", map[string]any{"name": "m", "engine": "mongodb", "host": "db1", "secret_mode": "stored", "uri": uri}); code != 400 || !strings.Contains(out, "option not allowed") {
			t.Errorf("saving a connection with %q: %d %s, want 400", uri, code, out)
		}
		opts := NewPipelineOpts{From: "mongodb", To: "mongodb", SourceURI: uri, TargetHost: "dst"}
		if _, err := mongoURIOf(opts, "source"); err == nil || !strings.HasPrefix(err.Error(), "source_uri") {
			t.Errorf("pipeline wizard accepted %q: %v", uri, err)
		}
	}
	e.fake.mu.Lock()
	calls := len(e.fake.got)
	e.fake.mu.Unlock()
	if calls != 0 {
		t.Fatalf("the checker was called %d times with a refused URI", calls)
	}
	// A plain SCRAM URI still reaches the checker.
	oper.must("POST", "/api/v1/pipeline-connections/test", map[string]any{"role": "source", "engine": "mongodb",
		"uri": "mongodb://u:p@db1:27017/?authMechanism=SCRAM-SHA-256&replicaSet=rs0"}, 200)
	oper.must("POST", "/api/v1/backup-connections/test", map[string]any{"engine": "mongodb", "host": "db1", "secret_mode": "stored",
		"uri": "mongodb://u:p@db1:27017/?authSource=admin"}, 200)
	if got := e.fake.last(); got.URI != "mongodb://u:p@db1:27017/?authSource=admin" {
		t.Fatalf("checker URI = %q", got.URI)
	}
}
