package web

import (
	"context"
	"errors"
	"net/http"

	"strand/internal/web/store"
)

// Account preferences of /api/v2: display language and colour theme, saved on the user record.

// v2Preferences is the body of GET/PUT /account/preferences. On PUT, omitted fields keep their value.
type v2Preferences struct {
	// Language: en | vi.
	Language string `json:"language,omitempty"`
	// Theme: auto (follow the operating system) | light | dark.
	Theme string `json:"theme,omitempty"`
}

var errNoUserRecord = errors.New("this session has no user account (legacy global token)")

func (s *Server) v2AccountRoutes() []v2Route {
	return []v2Route{
		{Method: "GET", Path: "/account/preferences", Perm: PermRead, Tag: "Account", Summary: "Get my display preferences",
			Response: v2Preferences{}, Errors: []int{503}, Handle: s.v2PreferencesGet},
		{Method: "PUT", Path: "/account/preferences", Perm: PermRead, Tag: "Account", Summary: "Change my display preferences",
			Description: "Omitted fields keep their value. The console applies the theme on the next page load (the toggle in the top bar also calls this).",
			Request:     v2Preferences{}, Response: v2Preferences{}, Errors: []int{400, 503}, Handle: s.v2PreferencesPut},
	}
}

// accountUser: the user record of the session.
func (s *Server) accountUser(ctx context.Context, sess *Session) (store.User, error) {
	if s.db == nil || s.db.st == nil {
		return store.User{}, errNoUserRecord
	}
	var u store.User
	var ok bool
	var err error
	if sess.UserID != 0 {
		u, ok, err = s.db.st.GetUserByID(ctx, sess.UserID)
	} else {
		u, ok, err = s.db.st.GetUser(ctx, sess.Username)
	}
	if err != nil {
		return store.User{}, err
	}
	if !ok {
		return store.User{}, errNoUserRecord
	}
	if u.Theme == "" { // rows written before migration 026 by an older Mem import
		u.Theme = store.ThemeAuto
	}
	return u, nil
}

func (s *Server) setUserTheme(ctx context.Context, sess *Session, theme string) error {
	u, err := s.accountUser(ctx, sess)
	if err != nil {
		return err
	}
	return s.db.st.SetUserTheme(ctx, u.ID, theme)
}

func (s *Server) v2PreferencesGet(w http.ResponseWriter, r *http.Request, sess *Session) {
	ctx, cancel := dbCtx()
	defer cancel()
	u, err := s.accountUser(ctx, sess)
	if err != nil {
		v2PrefErr(w, err)
		return
	}
	v2Write(w, http.StatusOK, v2Preferences{Language: s.userLanguage(sess, nil), Theme: u.Theme})
}

func (s *Server) v2PreferencesPut(w http.ResponseWriter, r *http.Request, sess *Session) {
	var req v2Preferences
	if !v2Decode(w, r, &req, false) {
		return
	}
	if req.Language != "" && req.Language != LangEN && req.Language != LangVI {
		v2Err(w, http.StatusBadRequest, "invalid_request", "language must be en or vi")
		return
	}
	if req.Theme != "" && !store.ValidTheme(req.Theme) {
		v2Err(w, http.StatusBadRequest, "invalid_request", "theme must be auto, light or dark")
		return
	}
	ctx, cancel := dbCtx()
	defer cancel()
	u, err := s.accountUser(ctx, sess)
	if err != nil {
		v2PrefErr(w, err)
		return
	}
	detail := map[string]any{}
	if req.Theme != "" {
		if err := s.db.st.SetUserTheme(ctx, u.ID, req.Theme); err != nil {
			v2PrefErr(w, err)
			return
		}
		u.Theme, detail["theme"] = req.Theme, req.Theme
	}
	if req.Language != "" {
		if err := s.db.st.SetUserLanguage(ctx, u.ID, req.Language); err != nil {
			v2PrefErr(w, err)
			return
		}
		s.userLangMu.Lock()
		if s.userLangs == nil {
			s.userLangs = make(map[string]string)
		}
		s.userLangs[sess.Username] = req.Language
		s.userLangMu.Unlock()
		detail["language"] = req.Language
	}
	if len(detail) > 0 {
		_ = s.audit.Log(AuditEntry{IP: s.clientIP(r), User: sess.Username, Action: "user.preference", Result: "ok", Detail: detail})
	}
	v2Write(w, http.StatusOK, v2Preferences{Language: s.userLanguage(sess, nil), Theme: u.Theme})
}

func v2PrefErr(w http.ResponseWriter, err error) {
	if errors.Is(err, errNoUserRecord) {
		v2Err(w, http.StatusForbidden, "user_required", err.Error())
		return
	}
	v2Err(w, http.StatusServiceUnavailable, "unavailable", "metadata database: "+err.Error())
}
