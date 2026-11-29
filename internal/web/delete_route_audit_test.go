package web

import (
	"os"
	"path/filepath"
	"testing"
)

// DELETE /api/v1/pipelines/{name} ran the delete action without writing an audit line, while
// POST .../actions/delete records "started" and the result.
func TestDeleteRouteIsAudited(t *testing.T) {
	e := opsEnv(t, false, nil)
	c, csrf := e.loginOK()
	if err := os.WriteFile(filepath.Join(filepath.Dir(e.bin), "exitcode"), []byte("1"), 0o600); err != nil {
		t.Fatal(err)
	}
	resp, body := e.do(c, "DELETE", "/api/v1/pipelines/orders", "", map[string]string{csrfHeader: csrf})
	assertNotDeleted(t, e, resp.StatusCode, body)
	lines := e.auditFor(ActDelete)
	if len(lines) != 2 || lines[0]["result"] != "started" || lines[1]["result"] != "error" || lines[0]["pipeline"] != "orders" {
		t.Fatalf("audit lines for DELETE: %v, want started then error for orders", lines)
	}
	if lines[0]["user"] == "" || lines[0]["user"] == nil {
		t.Fatalf("audit line has no user: %v", lines[0])
	}
}
