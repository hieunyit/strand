package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"strand/internal/admin"
	"strand/internal/testutil"
	"strand/internal/web"
	"strand/internal/web/store"
)

// mcpFakePipeline answers the admin socket like a running pipeline.
type mcpFakePipeline struct{}

func (mcpFakePipeline) Top(context.Context) (*admin.TopInfo, error) {
	return &admin.TopInfo{PipelineID: "orders", State: "streaming", LagSeconds: 2.5, Throughput: 120, Zone: "green",
		Progress: 50, TablesDone: 1, TablesTotal: 2, SnapshotTables: []string{"app.items"}}, nil
}
func (mcpFakePipeline) Pause(context.Context) (*admin.PauseResult, error) {
	panic("MCP must not pause a pipeline")
}
func (mcpFakePipeline) Resume(context.Context, bool) (*admin.ResumeResult, error) {
	panic("MCP must not resume a pipeline")
}
func (mcpFakePipeline) ThrottleSet(context.Context, admin.Request) (*admin.ThrottleResult, error) {
	panic("MCP must not throttle a pipeline")
}
func (mcpFakePipeline) CheckpointShow(context.Context) (*admin.CheckpointResult, error) {
	return &admin.CheckpointResult{PipelineID: "orders", Epoch: 3, Applied: "3E11FA47-71CA-11E1-9E33-C80AA9429562:1-77"}, nil
}
func (mcpFakePipeline) CheckpointRewind(context.Context, string) (*admin.CheckpointResult, error) {
	panic("MCP must not rewind a checkpoint")
}
func (mcpFakePipeline) Status(context.Context) (*admin.StatusInfo, error) {
	return &admin.StatusInfo{PipelineID: "orders", State: "streaming", Epoch: 3, Workers: 4, AppliedTxns: 900, AppliedRows: 12345}, nil
}
func (mcpFakePipeline) Tables(context.Context) ([]admin.TableInfo, error) {
	return []admin.TableInfo{{Table: "app.orders", State: "done", ProgressPct: 100, Inserts: 7},
		{Table: "app.items", State: "running", ProgressPct: 40, RowsCopied: 400, RowsEstimate: 1000}}, nil
}
func (mcpFakePipeline) Events(context.Context) ([]admin.EventRecord, error) {
	t0 := time.Date(2026, 12, 1, 8, 0, 0, 0, time.UTC)
	return []admin.EventRecord{
		{Time: t0, Level: "WARN", Message: "snapshot slow", Attrs: map[string]string{"table": "app.items"}},
		{Time: t0.Add(time.Minute), Level: "ERROR", Message: "dial mysql://repl:McpLeakyPw@10.0.0.1:3306/app failed",
			Attrs: map[string]string{"dsn": "postgres://strand:McpAttrPw@10.0.0.2/app"}},
	}, nil
}

const mcpPipelineYAML = `version: 1
name: %s
source:
  kind: mysql
  dsn: "repl:McpSrcSecret@tcp(10.0.0.1:3306)/app"
target:
  kind: postgres
  host: 10.0.0.2
  user: strand
  password: McpTgtSecret
  database: app
tables:
  include: ["app.*"]
observability:
  admin_socket: %s
`

// `strand mcp` answered only backup catalog questions. It now also lists the registered pipelines with
// their live state (admin socket), describes one pipeline, its tables and its recent errors, read-only and
// without connection passwords; a stopped pipeline and an unreadable configuration are reported as such.
func TestMCPPipelineTools(t *testing.T) {
	if testing.Short() {
		t.Skip("integration test (-short)")
	}
	dsn := testutil.NewPostgresDSN(t)
	ctx := context.Background()
	st, err := store.Open(ctx, dsn, store.OpenOptions{MaxWait: 10 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	dir, err := os.MkdirTemp("", "mcp")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	sock := filepath.Join(dir, "o.sock")
	srv := admin.NewServer(sock, mcpFakePipeline{}, nil)
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = srv.Close() })
	suffix := fmt.Sprintf("%d", time.Now().UnixNano()%1_000_000)
	orders, stopped, broken := "mcporders"+suffix, "mcpstopped"+suffix, "mcpbroken"+suffix
	for _, p := range []store.Pipeline{
		{Name: orders, ConfigPath: filepath.Join(dir, orders+".yaml"), ConfigYAML: fmt.Sprintf(mcpPipelineYAML, orders, sock), HasConfig: true, Origin: store.OriginCreated, Tags: "prod"},
		{Name: stopped, ConfigPath: filepath.Join(dir, stopped+".yaml"), ConfigYAML: fmt.Sprintf(mcpPipelineYAML, stopped, filepath.Join(dir, "gone.sock")), HasConfig: true, Origin: store.OriginCreated},
		{Name: broken, ConfigPath: filepath.Join(dir, broken+".yaml"), ConfigYAML: "version: 1\nname: " + broken + "\nbogus_key: 1\n", HasConfig: true, Origin: store.OriginCreated},
	} {
		if err := st.UpsertPipeline(ctx, p); err != nil {
			t.Fatal(err)
		}
	}

	t.Setenv(web.EnvDatabaseDSN, dsn)
	old := cfgPath
	cfgPath = ""
	defer func() { cfgPath = old }()
	calls := []string{
		`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"t","version":"1"}}}`,
		`{"jsonrpc":"2.0","method":"notifications/initialized"}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"list_pipelines","arguments":{}}}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"get_pipeline","arguments":{"pipeline":"` + orders + `"}}}`,
		`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"pipeline_tables","arguments":{"pipeline":"` + orders + `","state":"running"}}}`,
		`{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"pipeline_events","arguments":{"pipeline":"` + orders + `"}}}`,
		`{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"get_pipeline","arguments":{"pipeline":"nosuch` + suffix + `"}}}`,
		`{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"pipeline_events","arguments":{"pipeline":"` + stopped + `"}}}`,
	}
	var out bytes.Buffer
	cmd := newMcpCmd()
	cmd.SetIn(strings.NewReader(strings.Join(calls, "\n") + "\n"))
	cmd.SetOut(&out)
	cmd.SetErr(&bytes.Buffer{})
	cmd.SetArgs(nil)
	if err := cmd.ExecuteContext(ctx); err != nil {
		t.Fatalf("strand mcp: %v", err)
	}
	for _, secret := range []string{"McpSrcSecret", "McpTgtSecret", "McpLeakyPw", "McpAttrPw"} {
		if strings.Contains(out.String(), secret) {
			t.Errorf("MCP output leaks %s", secret)
		}
	}
	texts := map[float64]string{}
	isErr := map[float64]bool{}
	sc := bufio.NewScanner(&out)
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	for sc.Scan() {
		var r struct {
			ID     float64 `json:"id"`
			Result struct {
				IsError bool `json:"isError"`
				Content []struct {
					Text string `json:"text"`
				} `json:"content"`
			} `json:"result"`
		}
		if json.Unmarshal(sc.Bytes(), &r) == nil && len(r.Result.Content) > 0 {
			texts[r.ID], isErr[r.ID] = r.Result.Content[0].Text, r.Result.IsError
		}
	}

	var list []map[string]any
	if isErr[2] || json.Unmarshal([]byte(texts[2]), &list) != nil {
		t.Fatalf("list_pipelines: %s", texts[2])
	}
	byName := map[string]map[string]any{}
	for _, p := range list {
		byName[fmt.Sprint(p["name"])] = p
	}
	o := byName[orders]
	if o == nil || o["running"] != true || o["lag_seconds"] != 2.5 || o["state"] != "streaming" ||
		fmt.Sprint(o["source"]) != "map[endpoint:repl@10.0.0.1:3306/app kind:mysql]" ||
		fmt.Sprint(o["target"]) != "map[endpoint:strand@10.0.0.2:5432/app kind:postgres]" {
		t.Errorf("running pipeline = %v", o)
	}
	if s := byName[stopped]; s == nil || s["running"] != false || !strings.Contains(fmt.Sprint(s["reason"]), "not running") {
		t.Errorf("stopped pipeline = %v", s)
	}
	if b := byName[broken]; b == nil || !strings.Contains(fmt.Sprint(b["config_error"]), "configuration cannot be read") {
		t.Errorf("broken pipeline = %v", b)
	}
	if !strings.Contains(texts[3], `"applied":"3E11FA47-71CA-11E1-9E33-C80AA9429562:1-77"`) || !strings.Contains(texts[3], `"applied_rows":12345`) ||
		!strings.Contains(texts[3], `"by_state":{"done":1,"running":1}`) || !strings.Contains(texts[3], `"errors":1`) {
		t.Errorf("get_pipeline: %s", texts[3])
	}
	if isErr[4] || !strings.Contains(texts[4], `"app.items"`) || strings.Contains(texts[4], `"app.orders"`) {
		t.Errorf("pipeline_tables state=running: %s", texts[4])
	}
	var events []map[string]any
	if isErr[5] || json.Unmarshal([]byte(texts[5]), &events) != nil || len(events) != 2 || events[0]["level"] != "ERROR" {
		t.Errorf("pipeline_events (newest first): %s", texts[5])
	}
	if !isErr[6] || texts[6] != "pipeline not found" {
		t.Errorf("unknown pipeline: %q", texts[6])
	}
	if !isErr[7] || !strings.Contains(texts[7], "not running") {
		t.Errorf("events of a stopped pipeline: %q", texts[7])
	}
	// Every call is audited.
	rows, err := st.ListAudit(ctx, 200)
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for _, r := range rows {
		if strings.Contains(string(r.Data), suffix) || r.Action == "mcp.list_pipelines" {
			seen[r.Action] = true
		}
	}
	for _, a := range []string{"mcp.list_pipelines", "mcp.get_pipeline", "mcp.pipeline_tables", "mcp.pipeline_events"} {
		if !seen[a] {
			t.Errorf("no audit row %s", a)
		}
	}
}
