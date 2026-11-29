package web

import (
	"strings"
	"testing"
)

// Pipelines created by the wizard keep their passwords sealed in the metadata database and no .env file
// is written, but the wizard and the config_dir setting still said a 0600 .env file held them.
func TestWizardTextDoesNotPromiseEnvFile(t *testing.T) {
	e := newEnv(t, nil)
	c, _ := e.loginOK()
	resp, page := e.do(c, "GET", "/pipelines/new", "", nil)
	if resp.StatusCode != 200 {
		t.Fatalf("/pipelines/new: %d", resp.StatusCode)
	}
	for _, stale := range []string{"encrypted <code>.env</code>", "<code>.env</code> file with the passwords", "config and .env of an existing"} {
		if strings.Contains(page, stale) {
			t.Errorf("/pipelines/new still says %q", stale)
		}
	}
	for _, d := range settingDefs {
		if d.Key == "config_dir" && strings.Contains(d.Help, ".env") && !strings.Contains(d.Help, "not in a file") {
			t.Errorf("config_dir help still says the form writes a .env: %q", d.Help)
		}
	}
}
