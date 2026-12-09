package admin

import (
	"errors"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

// Two processes of one pipeline starting at once on a stale socket file (left by a crash) could both
// remove it and bind: one listener ended on an unlinked inode, and when the instance that lost the
// pipeline lock exited, its Close removed the winner's socket file. Start is now serialised by a flock:
// exactly one starts, the other gets ErrSocketInUse and never touches the path.
func TestStartConcurrentOnStaleSocket(t *testing.T) {
	dir, err := os.MkdirTemp("", "adm")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	sock := filepath.Join(dir, "p.sock")
	for i := 0; i < 200; i++ {
		// A stale socket: bound, then the listener is gone without unlinking the path.
		l, err := net.Listen("unix", sock)
		if err != nil {
			t.Fatal(err)
		}
		l.(*net.UnixListener).SetUnlinkOnClose(false)
		_ = l.Close()

		a, b := NewServer(sock, nil, nil), NewServer(sock, nil, nil)
		var wg sync.WaitGroup
		errs := make([]error, 2)
		for j, s := range []*Server{a, b} {
			wg.Add(1)
			go func(j int, s *Server) { defer wg.Done(); errs[j] = s.Start() }(j, s)
		}
		wg.Wait()
		started := 0
		var winner, loser *Server
		for j, e := range errs {
			switch {
			case e == nil:
				started++
				winner = []*Server{a, b}[j]
			case errors.Is(e, ErrSocketInUse):
				loser = []*Server{a, b}[j]
			default:
				t.Fatalf("round %d: unexpected start error %v", i, e)
			}
		}
		if started != 1 || loser == nil {
			t.Fatalf("round %d: %d servers started (errors %v)", i, started, errs)
		}
		_ = loser.Close()
		if c, err := net.Dial("unix", sock); err != nil {
			t.Fatalf("round %d: the winner's socket is gone after the loser exited: %v", i, err)
		} else {
			_ = c.Close()
		}
		_ = winner.Close()
	}
}
