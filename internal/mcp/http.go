package mcp

import (
	"bytes"
	"context"
	"io"
	"net/http"
)

// Streamable HTTP transport (stateless): each POST carries one JSON-RPC message and gets its response as
// application/json; a notification gets 202 Accepted. There is no session and no server-initiated stream
// (GET answers 405), so a client may call tools/list or tools/call without initializing first. The caller
// authenticates the request and decides who may call it; Connect builds the services for that caller.

// HTTPServices are the services and options of one authenticated HTTP request.
type HTTPServices struct {
	Backups BackupService
	Options []Option
}

// HTTPHandler returns the MCP endpoint. connect is called once per request, after the caller's own
// authentication.
func HTTPHandler(connect func(r *http.Request) HTTPServices) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			http.Error(w, "MCP over HTTP: send JSON-RPC messages with POST (no server-initiated stream)", http.StatusMethodNotAllowed)
			return
		}
		body, err := io.ReadAll(io.LimitReader(r.Body, maxInputBytes+1))
		if err != nil {
			http.Error(w, "read request body", http.StatusBadRequest)
			return
		}
		if len(body) > maxInputBytes {
			http.Error(w, "request body too large", http.StatusRequestEntityTooLarge)
			return
		}
		svc := connect(r)
		var out bytes.Buffer
		conn := &connection{ctx: r.Context(), out: &out, service: svc.Backups, active: make(map[string]context.CancelFunc), stateless: true, ready: true}
		for _, o := range svc.Options {
			o(conn)
		}
		conn.handle(bytes.TrimSpace(body))
		conn.wg.Wait()
		if out.Len() == 0 {
			w.WriteHeader(http.StatusAccepted)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		_, _ = w.Write(bytes.TrimSpace(out.Bytes()))
	})
}
