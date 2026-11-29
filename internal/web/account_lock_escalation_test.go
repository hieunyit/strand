package web

import (
	"context"
	"fmt"
	"net/http/httptest"
	"testing"
	"time"

	"strand/internal/web/store"
)

// The per-account lock was meant to double for every further run of MaxFailedLogins bad passwords, but
// the failure count was reset when a lock expired, so every lock lasted one minute.
func TestAccountLockEscalates(t *testing.T) {
	e := newEnv(t, nil)
	ctx := context.Background()
	h, _ := HashPassword("SecurePassword123!")
	if _, err := e.srv.db.st.CreateUser(ctx, store.User{Username: "esc", PasswordHash: h, Role: store.RoleViewer}); err != nil {
		t.Fatal(err)
	}
	n := 0
	fail := func() {
		n++
		r := httptest.NewRequest("POST", "/api/v1/login", nil)
		r.Header.Set("Sec-Fetch-Site", "same-origin")
		r.RemoteAddr = fmt.Sprintf("192.0.2.%d:1234", n) // a new address each time: only the account lock applies
		if st, msg, _, _ := e.srv.checkLogin(r, "esc", "WrongPassword123!"); st == 0 {
			t.Fatalf("bad password accepted: %s", msg)
		}
	}
	lockFor := func() time.Duration {
		u, _, _ := e.srv.db.st.GetUser(ctx, "esc")
		if u.LockedUntil == nil {
			return 0
		}
		return u.LockedUntil.Sub(e.clock.Now())
	}
	for _, want := range []time.Duration{time.Minute, 2 * time.Minute, 4 * time.Minute} {
		for i := 0; i < MaxFailedLogins; i++ {
			fail()
		}
		if got := lockFor(); got < want-time.Second || got > want+time.Second {
			t.Fatalf("after another %d bad passwords: locked for %s, want %s", MaxFailedLogins, got, want)
		}
		e.clock.Advance(want + time.Second)
	}
	// A quiet day forgets the earlier failures.
	e.clock.Advance(25 * time.Hour)
	for i := 0; i < MaxFailedLogins; i++ {
		fail()
	}
	if got := lockFor(); got < time.Minute-time.Second || got > time.Minute+time.Second {
		t.Fatalf("after a quiet day: locked for %s, want 1m", got)
	}
}
