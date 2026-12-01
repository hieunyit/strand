package mcp

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"sync"
	"testing"
)

type fakePipelines struct {
	mu    sync.Mutex
	calls []string
}

func (f *fakePipelines) record(s string) {
	f.mu.Lock()
	f.calls = append(f.calls, s)
	f.mu.Unlock()
}

func (f *fakePipelines) ListPipelines(context.Context) ([]Record, error) {
	f.record("list")
	return []Record{{"name": "orders", "running": true, "lag_seconds": 0.5}}, nil
}

func (f *fakePipelines) GetPipeline(_ context.Context, name string) (Record, error) {
	f.record("get " + name)
	if name == "boom" {
		return nil, errors.New("dial unix /run/strand/boom.sock: secret detail")
	}
	if name != "orders" {
		return nil, ErrPipelineNotFound
	}
	return Record{"name": name}, nil
}

func (f *fakePipelines) PipelineTables(_ context.Context, name, state string, limit int) ([]Record, error) {
	f.record("tables " + name + " " + state + " " + strconv.Itoa(limit))
	return []Record{}, nil
}

func (f *fakePipelines) PipelineEvents(_ context.Context, name, level string, limit int) ([]Record, error) {
	f.record("events " + name + " " + level + " " + strconv.Itoa(limit))
	return []Record{}, nil
}

// The pipeline tools: validated arguments reach the service, unknown arguments and names are refused, a
// missing pipeline and a service failure give fixed messages, and without a pipeline service the tools
// answer that it is unavailable.
func TestPipelineTools(t *testing.T) {
	f := &fakePipelines{}
	a := &recAuditor{}
	c := start(t, &fakeService{}, WithAuditor(a), WithPipelines(f))
	c.init()
	call := func(id int, name, args string) (string, bool) {
		t.Helper()
		c.send(`{"jsonrpc":"2.0","id":` + strconv.Itoa(id) + `,"method":"tools/call","params":{"name":"` + name + `","arguments":` + args + `}}`)
		return toolText(t, c.recv())
	}
	if txt, isErr := call(10, "list_pipelines", `{}`); isErr || !strings.Contains(txt, `"orders"`) {
		t.Fatalf("list_pipelines = %s", txt)
	}
	if txt, isErr := call(11, "get_pipeline", `{"pipeline":"orders"}`); isErr || !strings.Contains(txt, `"orders"`) {
		t.Fatalf("get_pipeline = %s", txt)
	}
	if txt, isErr := call(12, "get_pipeline", `{"pipeline":"nope"}`); !isErr || txt != "pipeline not found" {
		t.Fatalf("missing pipeline = %q", txt)
	}
	if txt, isErr := call(13, "get_pipeline", `{"pipeline":"boom"}`); !isErr || strings.Contains(txt, "secret") || txt != "pipeline service request failed" {
		t.Fatalf("service failure = %q", txt)
	}
	if _, isErr := call(14, "pipeline_tables", `{"pipeline":"orders","state":"running","limit":5}`); isErr {
		t.Fatal("pipeline_tables refused valid arguments")
	}
	if _, isErr := call(15, "pipeline_events", `{"pipeline":"orders","level":"error"}`); isErr {
		t.Fatal("pipeline_events refused valid arguments")
	}
	for i, bad := range []struct{ tool, args string }{
		{"get_pipeline", `{}`},
		{"get_pipeline", `{"pipeline":"../etc"}`},
		{"get_pipeline", `{"pipeline":"orders","x":1}`},
		{"pipeline_tables", `{"pipeline":"orders","state":"weird"}`},
		{"pipeline_tables", `{"pipeline":"orders","limit":0}`},
		{"pipeline_events", `{"pipeline":"orders","level":"INFO"}`},
		{"list_pipelines", `{"all":true}`},
		{"pause_pipeline", `{"pipeline":"orders"}`},
	} {
		if txt, isErr := call(20+i, bad.tool, bad.args); !isErr {
			t.Errorf("%s %s accepted: %s", bad.tool, bad.args, txt)
		}
	}
	f.mu.Lock()
	got := strings.Join(f.calls, ";")
	f.mu.Unlock()
	if got != "list;get orders;get nope;get boom;tables orders running 5;events orders ERROR 200" {
		t.Fatalf("service calls = %s", got)
	}

	// No pipeline service: the tools say so.
	c2 := start(t, &fakeService{})
	c2.init()
	c2.send(`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"list_pipelines","arguments":{}}}`)
	if txt, isErr := toolText(t, c2.recv()); !isErr || txt != "pipeline service is unavailable" {
		t.Fatalf("without a pipeline service = %q", txt)
	}
}
