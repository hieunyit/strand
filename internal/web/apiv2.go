package web

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

// API v2 (/api/v2): every endpoint is declared once in a v2Route. The same table registers the handler,
// gives the RBAC permission of the route and generates the OpenAPI document (apiv2_openapi.go), so the
// documentation cannot drift from the code. Handlers are thin: they call the same actions, job runner and
// store as the console and /api/v1, with the same audit lines and safety checks.

const v2Prefix = "/api/v2"

// v2Route declares one endpoint.
type v2Route struct {
	Method string
	Path   string // relative to /api/v2, ServeMux syntax ("/pipelines/{name}")
	Perm   Permission
	Tag    string
	// Summary is one line; Description may be longer (markdown).
	Summary, Description string
	// Request is a zero value of the JSON body type (nil: no body). Response is a zero value of the success body
	// (nil: no body). Status is the success status (default 200).
	Request, Response any
	Status            int
	// RawResponse: the success body is not JSON (text/plain, text/yaml, application/octet-stream).
	RawResponse string
	Query       []v2Param
	// Errors lists the error statuses the endpoint can return besides 401/403 (documented in the spec).
	Errors []int
	Handle authedHandler
}

// v2Param documents a query parameter.
type v2Param struct {
	Name, Type, Description string
	Required                bool
}

// v2ErrorBody is the body of every v2 error.
type v2ErrorBody struct {
	Error v2Error `json:"error"`
}

type v2Error struct {
	// Code is stable and machine-readable: a Strand error code (exit-code names such as schema_change_pending,
	// missing_pk) or a generic one (invalid_request, not_found, conflict, forbidden, unauthenticated...).
	Code    string         `json:"code"`
	Message string         `json:"message"`
	Details map[string]any `json:"details,omitempty"`
}

// v2Page is the envelope of every list.
type v2Page[T any] struct {
	Items []T `json:"items"`
	// NextCursor is set when more items follow: pass it as ?cursor= to get them.
	NextCursor string `json:"next_cursor,omitempty"`
}

// v2JobAccepted is the 202 body of an operation that runs as a job.
type v2JobAccepted struct {
	Job     JobStatus `json:"job"`
	Message string    `json:"message,omitempty"`
}

// v2Perms: "METHOD /api/v2/path" -> permission, filled when the routes are registered (identical for every
// Server). RequiredPermissionForRequest reads it through the ServeMux pattern of the request.
var (
	v2PermsMu sync.RWMutex
	v2Perms   = map[string]Permission{}
)

func v2Permission(r *http.Request) (Permission, bool) {
	if !strings.HasPrefix(r.URL.Path, v2Prefix+"/") {
		return "", false
	}
	v2PermsMu.RLock()
	defer v2PermsMu.RUnlock()
	p, ok := v2Perms[r.Pattern]
	return p, ok
}

// registerV2 registers every v2 route on mux.
func (s *Server) registerV2(mux *http.ServeMux) {
	routes := s.v2Routes()
	v2PermsMu.Lock()
	for _, rt := range routes {
		v2Perms[rt.Method+" "+v2Prefix+rt.Path] = rt.Perm
	}
	v2PermsMu.Unlock()
	for _, rt := range routes {
		mux.Handle(rt.Method+" "+v2Prefix+rt.Path, s.auth(true, rt.Handle))
	}
	mux.Handle("GET /api/docs", s.auth(false, s.pageAPIDocs))
	// Unknown /api/v2 paths answer in the v2 error format instead of the console's 404 page.
	mux.Handle(v2Prefix+"/", s.auth(true, func(w http.ResponseWriter, r *http.Request, _ *Session) {
		v2Err(w, http.StatusNotFound, "not_found", "no such API endpoint: "+r.Method+" "+r.URL.Path)
	}))
}

// v2Routes is the complete v2 route table.
func (s *Server) v2Routes() []v2Route {
	var out []v2Route
	out = append(out, s.v2MetaRoutes()...)
	out = append(out, s.v2TokenRoutes()...)
	out = append(out, s.v2AccountRoutes()...)
	out = append(out, s.v2JobRoutes()...)
	out = append(out, s.v2PipelineRoutes()...)
	out = append(out, s.v2OpsRoutes()...)
	out = append(out, s.v2AdminRoutes()...)
	out = append(out, s.v2BackupRoutes()...)
	out = append(out, s.v2SeedRoutes()...)
	return out
}

func isV2Request(r *http.Request) bool { return strings.HasPrefix(r.URL.Path, v2Prefix+"/") }

// v2Write writes a JSON success body.
func v2Write(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	if v != nil {
		enc := json.NewEncoder(w)
		enc.SetIndent("", "  ")
		_ = enc.Encode(v)
	}
}

// v2Err writes a v2 error.
func v2Err(w http.ResponseWriter, status int, code, msg string) {
	v2ErrDetails(w, status, code, msg, nil)
}

func v2ErrDetails(w http.ResponseWriter, status int, code, msg string, details map[string]any) {
	if code == "" {
		code = v2CodeForStatus(status)
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v2ErrorBody{Error: v2Error{Code: code, Message: msg, Details: details}})
}

// v2CodeForStatus is the generic code of a status when no specific code is known.
func v2CodeForStatus(status int) string {
	switch status {
	case http.StatusBadRequest:
		return "invalid_request"
	case http.StatusUnauthorized:
		return "unauthenticated"
	case http.StatusForbidden:
		return "forbidden"
	case http.StatusNotFound:
		return "not_found"
	case http.StatusConflict:
		return "conflict"
	case http.StatusUnprocessableEntity:
		return "validation_failed"
	case http.StatusTooManyRequests:
		return "rate_limited"
	case http.StatusNotImplemented:
		return "not_implemented"
	case http.StatusServiceUnavailable:
		return "unavailable"
	case http.StatusBadGateway:
		return "upstream_failed"
	}
	return "internal_error"
}

// v2ErrFrom writes err: an *ActionError keeps its status; anything else is a 500. A Strand error code in the
// message ("[schema_change_pending] ...", "Error [missing_pk]: ...") becomes the error code.
func v2ErrFrom(w http.ResponseWriter, err error, fallback int) {
	status := fallback
	var ae *ActionError
	if errors.As(err, &ae) {
		status = ae.Status
	}
	v2Err(w, status, strandCodeIn(err.Error(), v2CodeForStatus(status)), err.Error())
}

// strandCodeIn finds a Strand error code written as "[code]" in a CLI message.
func strandCodeIn(msg, fallback string) string {
	if i := strings.Index(msg, "["); i >= 0 {
		if j := strings.Index(msg[i:], "]"); j > 1 {
			c := msg[i+1 : i+j]
			if c != "" && strings.Trim(c, "abcdefghijklmnopqrstuvwxyz_0123456789") == "" {
				return c
			}
		}
	}
	return fallback
}

// v2Decode reads a JSON body into v: at most 1 MiB, unknown fields refused, exactly one JSON value. An empty
// body leaves v unchanged when allowEmpty.
func v2Decode(w http.ResponseWriter, r *http.Request, v any, allowEmpty bool) bool {
	r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		if errors.Is(err, io.EOF) && allowEmpty {
			return true
		}
		v2Err(w, http.StatusBadRequest, "invalid_request", "invalid JSON body: "+err.Error())
		return false
	}
	if dec.More() {
		v2Err(w, http.StatusBadRequest, "invalid_request", "invalid JSON body: more than one JSON value")
		return false
	}
	return true
}

// v2Paginate cuts items by ?limit (default 50, max 500) and ?cursor (opaque offset).
func v2Paginate[T any](w http.ResponseWriter, r *http.Request, items []T) (v2Page[T], bool) {
	limit := 50
	if l := r.URL.Query().Get("limit"); l != "" {
		n, err := strconv.Atoi(l)
		if err != nil || n < 1 || n > 500 {
			v2Err(w, http.StatusBadRequest, "invalid_request", "limit must be 1..500")
			return v2Page[T]{}, false
		}
		limit = n
	}
	off := 0
	if c := r.URL.Query().Get("cursor"); c != "" {
		b, err := base64.RawURLEncoding.DecodeString(c)
		n, err2 := strconv.Atoi(strings.TrimPrefix(string(b), "o:"))
		if err != nil || err2 != nil || n < 0 || !strings.HasPrefix(string(b), "o:") {
			v2Err(w, http.StatusBadRequest, "invalid_request", "invalid cursor")
			return v2Page[T]{}, false
		}
		off = n
	}
	if items == nil {
		items = []T{}
	}
	if off > len(items) {
		off = len(items)
	}
	end := off + limit
	page := v2Page[T]{}
	if end < len(items) {
		page.NextCursor = base64.RawURLEncoding.EncodeToString([]byte("o:" + strconv.Itoa(end)))
	} else {
		end = len(items)
	}
	page.Items = append([]T{}, items[off:end]...)
	return page, true
}

// v2Accepted answers 202 for an operation started as a job.
func v2Accepted(w http.ResponseWriter, s *Server, res ActionResult) {
	if res.JobID == "" {
		v2Write(w, http.StatusOK, res)
		return
	}
	j, _ := s.jobRunner().Get(res.JobID)
	if j.ID == "" {
		j.ID = res.JobID
	}
	w.Header().Set("Location", v2Prefix+"/jobs/"+res.JobID)
	v2Write(w, http.StatusAccepted, v2JobAccepted{Job: j, Message: res.Message})
}

// v2Pipeline finds the pipeline of the {name} path value or answers 404.
func (s *Server) v2Pipeline(w http.ResponseWriter, r *http.Request) *Pipeline {
	name := r.PathValue("name")
	p := s.reg.Get(name)
	if p == nil {
		v2Err(w, http.StatusNotFound, "pipeline_not_found", fmt.Sprintf("pipeline %q does not exist", name))
	}
	return p
}

// v2RunAction runs a registered pipeline action with the audit of POST /api/v1/.../actions/{action} and
// answers in the v2 format (202 + Location when it started a job).
func (s *Server) v2RunAction(w http.ResponseWriter, r *http.Request, sess *Session, p *Pipeline, action string, args map[string]string) {
	_ = http.NewResponseController(w).SetWriteDeadline(time.Now().Add(actionTimeout + 10*time.Second))
	res, err := s.runActionAudited(r, sess, p, action, args)
	if err != nil {
		v2ErrFrom(w, err, http.StatusBadGateway)
		return
	}
	v2Accepted(w, s, res)
}
