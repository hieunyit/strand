package web

import (
	"encoding/json"
	"regexp"
	"testing"
)

// /help/schema linked "Download Schema" to /api/v1/config/schema, which had no handler (404).
func TestSchemaDownloadLinkWorks(t *testing.T) {
	e := newEnv(t, nil)
	c, _ := e.loginOK()
	resp, page := e.do(c, "GET", "/help/schema", "", nil)
	if resp.StatusCode != 200 {
		t.Fatalf("/help/schema: %d", resp.StatusCode)
	}
	m := regexp.MustCompile(`href="(/api/v1/config/schema)"`).FindStringSubmatch(page)
	if m == nil {
		t.Fatal("/help/schema has no Download Schema link")
	}
	resp, body := e.do(c, "GET", m[1], "", nil)
	if resp.StatusCode != 200 {
		t.Fatalf("GET %s: %d", m[1], resp.StatusCode)
	}
	var schema map[string]any
	if err := json.Unmarshal([]byte(body), &schema); err != nil || schema["$schema"] == nil {
		t.Fatalf("GET %s is not the JSON Schema: %v", m[1], err)
	}
}
