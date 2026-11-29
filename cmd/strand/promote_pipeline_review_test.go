package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// promote -c kept the pipeline id "default" unless --pipeline was passed, so the catch-up check read the
// checkpoint of another pipeline. The id now comes from the config, and a different --pipeline is refused.
func TestPromotePipelineIDFollowsConfig(t *testing.T) {
	old := cfgPath
	defer func() { cfgPath = old }()
	cfgPath = filepath.Join(t.TempDir(), "orders.yaml")
	yml := "version: 1\nname: orders\nsource: { kind: mysql, dsn: \"root:x@tcp(127.0.0.1:1)/\" }\ntarget: { kind: mysql, dsn: \"root:x@tcp(127.0.0.1:1)/strand\" }\ntables: { include: [\"app.*\"] }\n"
	if err := os.WriteFile(cfgPath, []byte(yml), 0o600); err != nil {
		t.Fatal(err)
	}
	cmd := newPromoteCmd()
	cmd.SetArgs([]string{"--target", "root:x@tcp(127.0.0.1:1)/", "--pipeline", "billing"})
	cmd.SilenceUsage, cmd.SilenceErrors = true, true
	err := cmd.Execute()
	if err == nil || !strings.Contains(err.Error(), `"orders"`) {
		t.Fatalf("promote -c orders.yaml --pipeline billing: %v", err)
	}
}
