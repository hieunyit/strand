package web

import (
	"bytes"
	"encoding/json"
	"net/http"
	"strings"
)

// v2Adapt runs an existing /api/v1 handler under a v2 route: success responses pass through unchanged, and
// a v1 error body ({"error": "..."}) is rewritten into the v2 error format with a code taken from the
// Strand error code in the message, or from the status.
func v2Adapt(h authedHandler) authedHandler {
	return func(w http.ResponseWriter, r *http.Request, sess *Session) {
		aw := &v2ErrRewriter{ResponseWriter: w}
		h(aw, r, sess)
		aw.finish()
	}
}

type v2ErrRewriter struct {
	http.ResponseWriter
	status  int
	errBody bytes.Buffer
	failed  bool // status >= 400: body is buffered and rewritten
	wrote   bool
}

func (w *v2ErrRewriter) WriteHeader(status int) {
	if w.wrote {
		return
	}
	w.wrote, w.status = true, status
	if status >= 400 {
		w.failed = true
		return
	}
	w.ResponseWriter.WriteHeader(status)
}

func (w *v2ErrRewriter) Write(b []byte) (int, error) {
	if !w.wrote {
		w.WriteHeader(http.StatusOK)
	}
	if w.failed {
		return w.errBody.Write(b)
	}
	return w.ResponseWriter.Write(b)
}

// Flush keeps streaming responses (SSE, job output) working.
func (w *v2ErrRewriter) Flush() {
	if f, ok := w.ResponseWriter.(http.Flusher); ok && !w.failed {
		f.Flush()
	}
}

func (w *v2ErrRewriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *v2ErrRewriter) finish() {
	if !w.failed {
		return
	}
	msg := strings.TrimSpace(w.errBody.String())
	var v1 map[string]any
	if json.Unmarshal(w.errBody.Bytes(), &v1) == nil {
		if m, ok := v1["error"].(string); ok {
			msg = m
		}
		delete(v1, "error")
	}
	var details map[string]any
	if len(v1) > 0 {
		details = v1
	}
	w.ResponseWriter.Header().Del("Content-Length")
	v2ErrDetails(w.ResponseWriter, w.status, strandCodeIn(msg, v2CodeForStatus(w.status)), msg, details)
}
