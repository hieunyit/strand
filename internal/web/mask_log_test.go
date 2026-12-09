package web

import (
	"strings"
	"testing"
)

// MaskSecrets protects pipeline logs, job output and error strings that viewers read. It missed common
// forms: environment assignments with a prefix (PGPASSWORD=, MYSQL_PWD=, STRAND_..._PASSWORD=), JSON and
// YAML "password": values, and passwords containing "@" in a DSN or URL.
func TestMaskSecretsCoversCommonForms(t *testing.T) {
	for _, in := range []string{
		"STRAND_PIPELINE_SOURCE_PASSWORD=Hunter2xyz",
		"PGPASSWORD=Hunter2xyz psql",
		"MYSQL_PWD=Hunter2xyz mysql",
		`{"user":"app","password":"Hunter2xyz"}`,
		"password: Hunter2xyz",
		"dial app:p@Hunter2xyz@tcp(10.0.0.1:3306)/app",
		"mysql://app:p@Hunter2xyz@10.0.0.1:3306/app",
		"token=Hunter2xyz&x=1",
	} {
		if out := MaskSecrets(in); strings.Contains(out, "Hunter2xyz") || strings.Contains(out, "Hunter2") {
			t.Errorf("MaskSecrets(%q) = %q", in, out)
		}
	}
	// Names of variables are not secrets and stay readable.
	if out := MaskSecrets("password_env=SRC_PW user=app"); !strings.Contains(out, "SRC_PW") || !strings.Contains(out, "user=app") {
		t.Errorf("over-masked: %q", out)
	}
}
