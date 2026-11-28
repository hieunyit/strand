package store_test

import (
	"context"
	"testing"
	"time"

	"strand/internal/testutil"
	"strand/internal/web/store"
)

// Review enterprise (P1): SetPasswordHash ghi bảng admin rồi bảng users (web đăng nhập bằng users) và bỏ qua
// lỗi của lần ghi thứ hai: `strand web passwd` báo thành công mà mật khẩu cũ vẫn đăng nhập được. Giờ hai lần
// ghi là một transaction và lỗi được trả về.
func TestPGSetPasswordHashFailsAsAWholeWhenTheLoginRowIsNotWritten(t *testing.T) {
	ctx := context.Background()
	p, err := store.Open(ctx, testutil.NewPostgresDSN(t), store.OpenOptions{MaxWait: 10 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	if err := p.SetPasswordHash(ctx, "hash-old"); err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{
		`CREATE FUNCTION refuse_users() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'injected: users is not writable'; END $$`,
		`CREATE TRIGGER refuse_users BEFORE INSERT OR UPDATE ON users FOR EACH ROW EXECUTE FUNCTION refuse_users()`,
	} {
		if _, err := p.DB().ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	if err := p.SetPasswordHash(ctx, "hash-new"); err == nil {
		t.Fatal("SetPasswordHash succeeded although the users row (used to log in) was not written")
	}
	a, _, err := p.Admin(ctx)
	if err != nil || a.PasswordHash != "hash-old" {
		t.Fatalf("admin password hash = %q (%v), want the old one kept", a.PasswordHash, err)
	}
	u, ok, err := p.GetUser(ctx, "admin")
	if err != nil || !ok || u.PasswordHash != "hash-old" {
		t.Fatalf("admin user hash = %q (%v %v)", u.PasswordHash, ok, err)
	}
}
