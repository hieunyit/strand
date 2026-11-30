package web

import (
	"encoding/json"
	"html"
	"io"
	"maps"
	"net/http"
	"reflect"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// OpenAPI 3.1 document generated from the v2 route table: paths, parameters, request and response schemas
// (from the Go types by reflection), security schemes and the common error body.

var (
	openAPIOnce sync.Once
	openAPIDoc  []byte
)

func (s *Server) v2OpenAPI(w http.ResponseWriter, _ *http.Request, _ *Session) {
	openAPIOnce.Do(func() {
		openAPIDoc, _ = json.MarshalIndent(s.openAPIDocument(), "", "  ")
	})
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	_, _ = w.Write(openAPIDoc)
}

var pathParamRE = regexp.MustCompile(`\{([a-zA-Z_][a-zA-Z0-9_]*)\.*\}`)

// openAPIDocument builds the document. It is deterministic (sorted schemas and paths) so tests can compare.
func (s *Server) openAPIDocument() map[string]any {
	g := &schemaGen{defs: map[string]any{}}
	g.defs["Error"] = g.schemaOf(reflect.TypeOf(v2ErrorBody{}))
	paths := map[string]map[string]any{}
	tags := map[string]bool{}
	for _, rt := range s.v2Routes() {
		path := pathParamRE.ReplaceAllString(rt.Path, "{$1}")
		op := map[string]any{
			"summary":     rt.Summary,
			"operationId": operationID(rt),
			"tags":        []string{rt.Tag},
		}
		tags[rt.Tag] = true
		desc := rt.Description
		if desc != "" {
			desc += "\n\n"
		}
		op["description"] = desc + "Required role: **" + roleName(rt.Perm) + "**."
		var params []any
		for _, m := range pathParamRE.FindAllStringSubmatch(rt.Path, -1) {
			params = append(params, map[string]any{"name": m[1], "in": "path", "required": true, "schema": map[string]any{"type": "string"}})
		}
		for _, q := range rt.Query {
			typ := q.Type
			if typ == "" {
				typ = "string"
			}
			params = append(params, map[string]any{"name": q.Name, "in": "query", "required": q.Required,
				"description": q.Description, "schema": map[string]any{"type": typ}})
		}
		if len(params) > 0 {
			op["parameters"] = params
		}
		if rt.Request != nil {
			op["requestBody"] = map[string]any{"required": true, "content": map[string]any{
				"application/json": map[string]any{"schema": g.schemaOf(reflect.TypeOf(rt.Request))}}}
		}
		status := rt.Status
		if status == 0 {
			status = http.StatusOK
		}
		ok := map[string]any{"description": http.StatusText(status)}
		switch {
		case rt.RawResponse != "":
			ok["content"] = map[string]any{rt.RawResponse: map[string]any{"schema": map[string]any{"type": "string"}}}
		case rt.Response != nil && status != http.StatusNoContent:
			ok["content"] = map[string]any{"application/json": map[string]any{"schema": g.schemaOf(reflect.TypeOf(rt.Response))}}
		}
		if _, job := rt.Response.(v2JobAccepted); job && status == http.StatusAccepted {
			ok["headers"] = map[string]any{"Location": map[string]any{"description": "the job: /api/v2/jobs/{id}", "schema": map[string]any{"type": "string"}}}
		}
		responses := map[string]any{strconv.Itoa(status): ok}
		errs := append([]int{http.StatusUnauthorized, http.StatusForbidden}, rt.Errors...)
		for _, e := range errs {
			responses[strconv.Itoa(e)] = map[string]any{"$ref": "#/components/responses/E" + strconv.Itoa(e)}
		}
		op["responses"] = responses
		if paths[path] == nil {
			paths[path] = map[string]any{}
		}
		paths[path][strings.ToLower(rt.Method)] = op
	}
	errResponses := map[string]any{}
	for _, st := range []int{400, 401, 403, 404, 409, 422, 429, 500, 502, 503} {
		errResponses["E"+strconv.Itoa(st)] = map[string]any{
			"description": http.StatusText(st),
			"content":     map[string]any{"application/json": map[string]any{"schema": map[string]any{"$ref": "#/components/schemas/Error"}}},
		}
	}
	tagNames := make([]string, 0, len(tags))
	for t := range tags {
		tagNames = append(tagNames, t)
	}
	sort.Strings(tagNames)
	var tagList []any
	for _, t := range tagNames {
		tagList = append(tagList, map[string]any{"name": t})
	}
	pathsOut := map[string]any{}
	for p, ops := range paths {
		pathsOut[p] = ops
	}
	return map[string]any{
		"openapi": "3.1.0",
		"info": map[string]any{
			"title":   "Strand Web API",
			"version": "2",
			"description": "REST API of Strand Web. Authenticate with `Authorization: Bearer <API token>` (create tokens under Account or " +
				"`POST /api/v2/account/tokens`), or with the console session cookie plus the `X-CSRF-Token` header for writes. " +
				"Errors share one body: `{\"error\": {\"code\", \"message\", \"details\"}}`. Lists return `{\"items\", \"next_cursor\"}`. " +
				"Long operations answer `202` with a job and a `Location` header; follow `/api/v2/jobs/{id}`.",
		},
		"servers":  []any{map[string]any{"url": v2Prefix}},
		"tags":     tagList,
		"paths":    pathsOut,
		"security": []any{map[string]any{"bearerAuth": []string{}}, map[string]any{"cookieAuth": []string{}}},
		"components": map[string]any{
			"schemas":   g.defs,
			"responses": errResponses,
			"securitySchemes": map[string]any{
				"bearerAuth": map[string]any{"type": "http", "scheme": "bearer", "description": "Personal API token (strand_...)"},
				"cookieAuth": map[string]any{"type": "apiKey", "in": "cookie", "name": sessionCookie,
					"description": "Console session; writes also need the X-CSRF-Token header"},
			},
		},
	}
}

func roleName(p Permission) string {
	switch p {
	case PermAdmin:
		return "admin"
	case PermOperator:
		return "operator"
	}
	return "viewer"
}

// operationID: method + path words, e.g. getPipelinesNameStatus.
func operationID(rt v2Route) string {
	var b strings.Builder
	b.WriteString(strings.ToLower(rt.Method))
	for _, part := range strings.FieldsFunc(rt.Path, func(r rune) bool { return r == '/' || r == '{' || r == '}' || r == '-' || r == '_' || r == '.' }) {
		b.WriteString(strings.ToUpper(part[:1]) + part[1:])
	}
	return b.String()
}

// schemaGen turns Go types into JSON Schema (OpenAPI 3.1 = JSON Schema 2020-12). Named struct types become
// components/schemas entries referenced by $ref.
type schemaGen struct {
	defs map[string]any
}

var timeType = reflect.TypeOf(time.Time{})

func (g *schemaGen) schemaOf(t reflect.Type) map[string]any {
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	switch {
	case t == timeType:
		return map[string]any{"type": "string", "format": "date-time"}
	}
	switch t.Kind() {
	case reflect.Bool:
		return map[string]any{"type": "boolean"}
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return map[string]any{"type": "integer"}
	case reflect.Float32, reflect.Float64:
		return map[string]any{"type": "number"}
	case reflect.String:
		return map[string]any{"type": "string"}
	case reflect.Slice, reflect.Array:
		if t.Elem().Kind() == reflect.Uint8 {
			return map[string]any{"type": "string", "contentEncoding": "base64"}
		}
		return map[string]any{"type": "array", "items": g.schemaOf(t.Elem())}
	case reflect.Map:
		return map[string]any{"type": "object", "additionalProperties": g.schemaOf(t.Elem())}
	case reflect.Interface:
		return map[string]any{}
	case reflect.Struct:
		name := schemaName(t)
		if name == "" {
			return g.structSchema(t)
		}
		if _, ok := g.defs[name]; !ok {
			g.defs[name] = map[string]any{} // placeholder: breaks recursion
			g.defs[name] = g.structSchema(t)
		}
		return map[string]any{"$ref": "#/components/schemas/" + name}
	}
	return map[string]any{}
}

// schemaName: the component name of a named struct ("" for anonymous structs). Generic instances such as
// v2Page[store.UserToken] get a readable name (Page_UserToken).
func schemaName(t reflect.Type) string {
	n := t.Name()
	if n == "" {
		return ""
	}
	if i := strings.Index(n, "["); i >= 0 {
		arg := n[i+1 : len(n)-1]
		if j := strings.LastIndex(arg, "."); j >= 0 {
			arg = arg[j+1:]
		}
		n = n[:i] + "_" + arg
	}
	n = strings.TrimPrefix(n, "v2")
	return strings.ToUpper(n[:1]) + n[1:]
}

func (g *schemaGen) structSchema(t reflect.Type) map[string]any {
	props := map[string]any{}
	var required []string
	for i := 0; i < t.NumField(); i++ {
		f := t.Field(i)
		if !f.IsExported() {
			continue
		}
		tag := f.Tag.Get("json")
		if tag == "-" {
			continue
		}
		name, opts, _ := strings.Cut(tag, ",")
		if f.Anonymous && name == "" {
			if emb, ok := g.structSchemaOf(f.Type); ok {
				for k, v := range emb["properties"].(map[string]any) {
					props[k] = v
				}
				if req, ok := emb["required"].([]string); ok {
					required = append(required, req...)
				}
				continue
			}
		}
		if name == "" {
			name = f.Name
		}
		fs := g.schemaOf(f.Type)
		if d := f.Tag.Get("doc"); d != "" {
			fs = maps.Clone(fs)
			fs["description"] = d // OpenAPI 3.1: allowed next to $ref
		}
		props[name] = fs
		if !strings.Contains(opts, "omitempty") && f.Type.Kind() != reflect.Pointer {
			required = append(required, name)
		}
	}
	out := map[string]any{"type": "object", "properties": props}
	if len(required) > 0 {
		sort.Strings(required)
		out["required"] = required
	}
	return out
}

func (g *schemaGen) structSchemaOf(t reflect.Type) (map[string]any, bool) {
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	if t.Kind() != reflect.Struct || t == timeType {
		return nil, false
	}
	return g.structSchema(t), true
}

// pageAPIDocs serves Swagger UI for /api/v2 (assets embedded under static/swagger, no external requests).
// The page carries the session CSRF token so "Try it out" works with the console session; Authorize takes an
// API token instead. swagger-ui.css uses data: images, so this page alone allows img-src data:.
func (s *Server) pageAPIDocs(w http.ResponseWriter, _ *http.Request, sess *Session) {
	w.Header().Set("Content-Security-Policy", "default-src 'self'; img-src 'self' data:; frame-ancestors 'none'; base-uri 'none'; form-action 'self'")
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	csrf := ""
	if sess != nil {
		csrf = sess.CSRF
	}
	_, _ = io.WriteString(w, `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<meta name="strand-csrf" content="`+html.EscapeString(csrf)+`">
<title>Strand Web API v2</title>
<link rel="stylesheet" href="/static/swagger/swagger-ui.css">
</head>
<body>
<div id="swagger-ui"></div>
<script src="/static/swagger/swagger-ui-bundle.js"></script>
<script src="/static/swagger/strand-init.js"></script>
</body>
</html>
`)
}
