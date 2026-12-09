package web

import (
	"context"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"strand/internal/web/store"
)

// API tokens: every token belongs to a user, acts with at most the user's role (Role caps it), and expires.
// The secret is shown once; the database keeps its SHA-256.

const (
	// TokenDefaultDays / TokenMaxDays: lifetime of a new token when none is given, and the longest allowed.
	TokenDefaultDays = 90
	TokenMaxDays     = 365
	tokenNameMax     = 100
	tokenDescMax     = 500
)

// TokenRequest describes a token to create.
type TokenRequest struct {
	// Name identifies the token in lists and audit lines (1-100 characters).
	Name string `json:"name"`
	// Description is free text (what uses the token).
	Description string `json:"description,omitempty"`
	// Role caps the token: viewer, operator or admin, at most the owner's role. Empty: the owner's role.
	Role store.Role `json:"role,omitempty"`
	// ExpiresInDays is the lifetime in days (1-365). 0: 90 days.
	ExpiresInDays int `json:"expires_in_days,omitempty"`
}

// TokenCreated is the answer to a token creation: the secret appears here only.
type TokenCreated struct {
	Token store.UserToken `json:"token"`
	// Secret is the bearer token ("strand_..."). It is shown once and cannot be read again.
	Secret string `json:"secret"`
}

// IssueToken validates req and creates a token for owner. createdBy is the user that asked (the owner or an
// admin); now is the clock.
func IssueToken(ctx context.Context, st store.Store, owner store.User, createdBy string, req TokenRequest, now time.Time) (store.UserToken, string, error) {
	name := strings.TrimSpace(req.Name)
	if name == "" || len(name) > tokenNameMax || strings.ContainsAny(name, "\x00\r\n") {
		return store.UserToken{}, "", BadRequest("token name must be 1-%d characters without line breaks", tokenNameMax)
	}
	desc := strings.TrimSpace(req.Description)
	if len(desc) > tokenDescMax || strings.ContainsRune(desc, 0) {
		return store.UserToken{}, "", BadRequest("token description must be at most %d characters", tokenDescMax)
	}
	role := req.Role
	if role != "" && !role.Valid() {
		return store.UserToken{}, "", BadRequest("role must be viewer, operator or admin")
	}
	if role != "" && !store.RoleAtMost(role, owner.Role) {
		return store.UserToken{}, "", &ActionError{Status: http.StatusForbidden, Msg: fmt.Sprintf("a token cannot have more rights than its user (%s)", owner.Role)}
	}
	// No role asked: the token gets owner.Role, which callers set to the asking session's role. An empty role
	// would mean "the user's full role", so a role-capped token could mint (or rotate into) an uncapped one.
	if role == "" {
		role = owner.Role
	}
	days := req.ExpiresInDays
	if days == 0 {
		days = TokenDefaultDays
	}
	if days < 1 || days > TokenMaxDays {
		return store.UserToken{}, "", BadRequest("expires_in_days must be 1-%d", TokenMaxDays)
	}
	if owner.Disabled {
		return store.UserToken{}, "", Conflict("user %q is disabled", owner.Username)
	}
	secret := NewAPIToken()
	exp := now.Add(time.Duration(days) * 24 * time.Hour).UTC()
	tok, err := st.CreateUserToken(ctx, store.UserToken{
		UserID: owner.ID, Name: name, Description: desc, Role: role, TokenHash: HashAPIToken(secret),
		TokenPrefix: secret[:min(len(secret), 12)], CreatedBy: createdBy, ExpiresAt: &exp, CreatedAt: now.UTC(),
	})
	if err != nil {
		return store.UserToken{}, "", err
	}
	tok.Username = owner.Username
	return tok, secret, nil
}

func (s *Server) v2TokenRoutes() []v2Route {
	tokenPage := v2Page[store.UserToken]{}
	return []v2Route{
		{Method: "GET", Path: "/account/tokens", Perm: PermRead, Tag: "Tokens", Summary: "List my API tokens",
			Description: "Tokens of the signed-in user, newest first, including revoked and expired ones. Secrets are never returned.",
			Response:    tokenPage, Query: v2PageParams(), Handle: s.v2MyTokens},
		{Method: "POST", Path: "/account/tokens", Perm: PermRead, Tag: "Tokens", Summary: "Create an API token",
			Description: "Creates a token for the signed-in user. The token acts with at most `role` (default: the user's role) and expires after `expires_in_days` (default 90, max 365). The secret is returned once.",
			Request:     TokenRequest{}, Response: TokenCreated{}, Status: http.StatusCreated, Errors: []int{400, 403}, Handle: s.v2CreateMyToken},
		{Method: "DELETE", Path: "/account/tokens/{id}", Perm: PermRead, Tag: "Tokens", Summary: "Revoke one of my API tokens",
			Status: http.StatusNoContent, Errors: []int{404}, Handle: s.v2RevokeMyToken},
		{Method: "POST", Path: "/account/tokens/{id}/rotate", Perm: PermRead, Tag: "Tokens", Summary: "Rotate one of my API tokens",
			Description: "Revokes the token and creates a new one with the same name, description, role and lifetime. The new secret is returned once.",
			Response:    TokenCreated{}, Status: http.StatusCreated, Errors: []int{404, 409}, Handle: s.v2RotateMyToken},
		{Method: "GET", Path: "/tokens", Perm: PermAdmin, Tag: "Tokens", Summary: "List the API tokens of every user (admin)",
			Description: "Filters: `user` (username), `active=true` (not revoked and not expired).",
			Response:    tokenPage, Query: append(v2PageParams(),
				v2Param{Name: "user", Type: "string", Description: "only the tokens of this user"},
				v2Param{Name: "active", Type: "boolean", Description: "true: only tokens that are neither revoked nor expired"}),
			Handle: s.v2AllTokens},
		{Method: "POST", Path: "/users/{username}/tokens", Perm: PermAdmin, Tag: "Tokens", Summary: "Create an API token for a user (admin)",
			Description: "For service accounts: create the user (role viewer/operator) then a token for it.",
			Request:     TokenRequest{}, Response: TokenCreated{}, Status: http.StatusCreated, Errors: []int{400, 404, 409}, Handle: s.v2CreateUserToken},
		{Method: "DELETE", Path: "/tokens/{id}", Perm: PermAdmin, Tag: "Tokens", Summary: "Revoke any API token (admin)",
			Status: http.StatusNoContent, Errors: []int{404}, Handle: s.v2RevokeAnyToken},
	}
}

func v2PageParams() []v2Param {
	return []v2Param{
		{Name: "limit", Type: "integer", Description: "items per page, 1-500 (default 50)"},
		{Name: "cursor", Type: "string", Description: "next_cursor of the previous page"},
	}
}

func (s *Server) v2MyTokens(w http.ResponseWriter, r *http.Request, sess *Session) {
	ctx, cancel := dbCtx()
	defer cancel()
	toks, err := s.db.st.ListUserTokens(ctx, sess.UserID)
	if err != nil {
		v2ErrFrom(w, err, http.StatusInternalServerError)
		return
	}
	if page, ok := v2Paginate(w, r, toks); ok {
		v2Write(w, http.StatusOK, page)
	}
}

// v2SessionUser: the user of the request (refused for the legacy global token, which has no user).
func (s *Server) v2SessionUser(w http.ResponseWriter, sess *Session) (store.User, bool) {
	if sess == nil || sess.UserID == 0 {
		v2Err(w, http.StatusForbidden, "user_required", "the legacy global API token has no user: sign in or use a personal API token")
		return store.User{}, false
	}
	ctx, cancel := dbCtx()
	defer cancel()
	u, ok, err := s.db.st.GetUser(ctx, sess.Username)
	if err != nil || !ok {
		v2Err(w, http.StatusUnauthorized, "unauthenticated", "user not found")
		return store.User{}, false
	}
	// A token never grants more than its cap: tokens created with this session's rights at most.
	u.Role = sess.Role
	return u, true
}

func (s *Server) v2CreateMyToken(w http.ResponseWriter, r *http.Request, sess *Session) {
	var req TokenRequest
	if !v2Decode(w, r, &req, false) {
		return
	}
	owner, ok := s.v2SessionUser(w, sess)
	if !ok {
		return
	}
	s.v2Issue(w, r, sess, owner, req)
}

func (s *Server) v2CreateUserToken(w http.ResponseWriter, r *http.Request, sess *Session) {
	var req TokenRequest
	if !v2Decode(w, r, &req, false) {
		return
	}
	ctx, cancel := dbCtx()
	defer cancel()
	owner, ok, err := s.db.st.GetUser(ctx, r.PathValue("username"))
	if err != nil || !ok {
		v2Err(w, http.StatusNotFound, "user_not_found", "user not found")
		return
	}
	s.v2Issue(w, r, sess, owner, req)
}

func (s *Server) v2Issue(w http.ResponseWriter, r *http.Request, sess *Session, owner store.User, req TokenRequest) {
	ctx, cancel := dbCtx()
	defer cancel()
	tok, secret, err := IssueToken(ctx, s.db.st, owner, sess.Username, req, s.now())
	detail := map[string]any{"token_name": req.Name, "owner": owner.Username, "role": string(req.Role), "expires_in_days": req.ExpiresInDays}
	if err != nil {
		detail["error"] = err.Error()
		_ = s.audit.Log(AuditEntry{IP: s.clientIP(r), User: sess.Username, Action: "token.create", Result: "error", Detail: detail})
		v2ErrFrom(w, err, http.StatusInternalServerError)
		return
	}
	detail["token_id"], detail["prefix"] = tok.ID, tok.TokenPrefix
	_ = s.audit.Log(AuditEntry{IP: s.clientIP(r), User: sess.Username, Action: "token.create", Result: "ok", Detail: detail})
	v2Write(w, http.StatusCreated, TokenCreated{Token: tok, Secret: secret})
}

// v2TokenByID reads {id}; ownerID > 0 restricts it to that user's tokens (404 otherwise).
func (s *Server) v2TokenByID(w http.ResponseWriter, r *http.Request, ownerID int64) (store.UserToken, bool) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil || id <= 0 {
		v2Err(w, http.StatusNotFound, "token_not_found", "token not found")
		return store.UserToken{}, false
	}
	ctx, cancel := dbCtx()
	defer cancel()
	tok, ok, err := s.db.st.GetUserToken(ctx, id)
	if err != nil {
		v2ErrFrom(w, err, http.StatusInternalServerError)
		return store.UserToken{}, false
	}
	if !ok || (ownerID > 0 && tok.UserID != ownerID) {
		v2Err(w, http.StatusNotFound, "token_not_found", "token not found")
		return store.UserToken{}, false
	}
	return tok, true
}

func (s *Server) v2Revoke(w http.ResponseWriter, r *http.Request, sess *Session, tok store.UserToken) {
	ctx, cancel := dbCtx()
	defer cancel()
	if err := s.db.st.RevokeUserToken(ctx, tok.ID, tok.UserID); err != nil {
		v2ErrFrom(w, err, http.StatusInternalServerError)
		return
	}
	_ = s.audit.Log(AuditEntry{IP: s.clientIP(r), User: sess.Username, Action: "token.revoke", Result: "ok",
		Detail: map[string]any{"token_id": tok.ID, "token_name": tok.Name, "owner": tok.Username, "prefix": tok.TokenPrefix}})
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) v2RevokeMyToken(w http.ResponseWriter, r *http.Request, sess *Session) {
	if sess.UserID == 0 {
		v2Err(w, http.StatusForbidden, "user_required", "the legacy global API token has no user")
		return
	}
	if tok, ok := s.v2TokenByID(w, r, sess.UserID); ok {
		s.v2Revoke(w, r, sess, tok)
	}
}

func (s *Server) v2RevokeAnyToken(w http.ResponseWriter, r *http.Request, sess *Session) {
	if tok, ok := s.v2TokenByID(w, r, 0); ok {
		s.v2Revoke(w, r, sess, tok)
	}
}

func (s *Server) v2RotateMyToken(w http.ResponseWriter, r *http.Request, sess *Session) {
	owner, ok := s.v2SessionUser(w, sess)
	if !ok {
		return
	}
	old, ok := s.v2TokenByID(w, r, sess.UserID)
	if !ok {
		return
	}
	if old.RevokedAt != nil {
		v2Err(w, http.StatusConflict, "token_revoked", "the token is already revoked: create a new one")
		return
	}
	days := TokenDefaultDays
	if old.ExpiresAt != nil {
		if d := int(old.ExpiresAt.Sub(old.CreatedAt).Hours()/24 + 0.5); d >= 1 && d <= TokenMaxDays {
			days = d
		}
	}
	ctx, cancel := dbCtx()
	defer cancel()
	tok, secret, err := IssueToken(ctx, s.db.st, owner, sess.Username, TokenRequest{Name: old.Name, Description: old.Description, Role: old.Role, ExpiresInDays: days}, s.now())
	if err != nil {
		v2ErrFrom(w, err, http.StatusInternalServerError)
		return
	}
	if err := s.db.st.RevokeUserToken(ctx, old.ID, old.UserID); err != nil {
		// The new token exists: revoke it too rather than leave two live tokens behind an error.
		_ = s.db.st.RevokeUserToken(ctx, tok.ID, tok.UserID)
		v2ErrFrom(w, err, http.StatusInternalServerError)
		return
	}
	_ = s.audit.Log(AuditEntry{IP: s.clientIP(r), User: sess.Username, Action: "token.rotate", Result: "ok",
		Detail: map[string]any{"old_token_id": old.ID, "token_id": tok.ID, "token_name": tok.Name, "prefix": tok.TokenPrefix}})
	v2Write(w, http.StatusCreated, TokenCreated{Token: tok, Secret: secret})
}

func (s *Server) v2AllTokens(w http.ResponseWriter, r *http.Request, _ *Session) {
	ctx, cancel := dbCtx()
	defer cancel()
	all, err := s.db.st.ListAllTokens(ctx)
	if err != nil {
		v2ErrFrom(w, err, http.StatusInternalServerError)
		return
	}
	user, active := r.URL.Query().Get("user"), r.URL.Query().Get("active")
	if active != "" && active != "true" && active != "false" {
		v2Err(w, http.StatusBadRequest, "invalid_request", "active must be true or false")
		return
	}
	now := s.now()
	out := make([]store.UserToken, 0, len(all))
	for _, t := range all {
		if user != "" && !strings.EqualFold(t.Username, user) {
			continue
		}
		live := t.RevokedAt == nil && !t.Expired(now)
		if (active == "true" && !live) || (active == "false" && live) {
			continue
		}
		out = append(out, t)
	}
	if page, ok := v2Paginate(w, r, out); ok {
		v2Write(w, http.StatusOK, page)
	}
}
