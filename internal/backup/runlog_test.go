package backup

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"
)

// A run's log keeps every line with a timestamp, joins lines split across writes, and stays bounded:
// the start and the end are kept, the middle is replaced by a note.
func TestRunLog(t *testing.T) {
	l := NewRunLog()
	l.now = func() time.Time { return time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC) }
	l.Printf("job %s started", "j1")
	_, _ = l.Write([]byte("[mysqldump] -- Retrieving "))
	_, _ = l.Write([]byte("table structure\n[mysqldump] done\npartial"))
	want := "2026-11-30 10:00:00.000 job j1 started\n2026-11-30 10:00:00.000 [mysqldump] -- Retrieving table structure\n" +
		"2026-11-30 10:00:00.000 [mysqldump] done\npartial"
	if got := l.String(); got != want {
		t.Fatalf("log =\n%s\nwant\n%s", got, want)
	}
	var nilLog *RunLog
	nilLog.Printf("ignored") // a run without a log (CLI one-off) logs nothing

	big := NewRunLog()
	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < 5000; i++ {
				big.Printf("writer %d line %05d %s", w, i, strings.Repeat("x", 40))
			}
		}(w)
	}
	wg.Wait()
	big.Printf("the last line")
	s := big.String()
	if len(s) > RunLogHead+RunLogTail+100 {
		t.Fatalf("log is %d bytes", len(s))
	}
	if !strings.Contains(s, "bytes of log left out") || !strings.HasSuffix(s, "the last line\n") || !strings.Contains(s[:200], "line 00000") {
		t.Fatalf("capped log keeps neither start nor end:\n%s...%s", s[:200], s[len(s)-200:])
	}
	for _, line := range strings.Split(strings.TrimSuffix(s, "\n"), "\n") {
		if !strings.Contains(line, "left out") && !strings.HasPrefix(line, "2026-") && !strings.HasPrefix(line, "20") {
			t.Fatalf("broken line %q", line)
		}
	}

	// Persist saves while lines arrive and stops with its context.
	p := NewRunLog()
	saved := make(chan string, 10)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		p.Persist(ctx, 10*time.Millisecond, func(_ context.Context, s string) { saved <- s })
		close(done)
	}()
	p.Printf("step one")
	select {
	case s := <-saved:
		if !strings.Contains(s, "step one") {
			t.Fatalf("saved %q", s)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("log not persisted")
	}
	cancel()
	<-done
	if ctx := ContextWithRunLog(context.Background(), p); RunLogFrom(ctx) != p || RunLogFrom(context.Background()) != nil {
		t.Fatal("run log context")
	}
}

// Error codes: a database statement cancelled by a timeout or a recovery conflict is not an operator
// cancel, and an account that logs in but lacks a grant is a permission problem, not bad credentials.
func TestNormalizeErrorCodeCases(t *testing.T) {
	for msg, want := range map[string]string{
		"pg_dump failed: exit status 1: ERROR:  canceling statement due to statement timeout":                                                                                                     ErrCodeTimeout,
		"pg_dump failed: exit status 1: ERROR:  canceling statement due to conflict with recovery":                                                                                                ErrCodeToolFailed,
		"mysqldump failed: exit status 2: mysqldump: Couldn't execute 'FLUSH TABLES WITH READ LOCK': Access denied; you need (at least one of) the RELOAD privilege(s) for this operation (1227)": ErrCodePermission,
		"mysqldump: Got error: 1044: Access denied for user 'bk'@'%' to database 'shop' when selecting the database":                                                                              ErrCodePermission,
		"pg_dump: error: query failed: ERROR:  permission denied for table orders":                                                                                                                ErrCodePermission,
		"mysqldump: Got error: 1045: Access denied for user 'bk'@'10.0.0.5' (using password: YES) when trying to connect":                                                                         ErrCodeAuthFailed,
		"pg_dump: error: connection failed: FATAL:  password authentication failed for user \"bk\"":                                                                                               ErrCodeAuthFailed,
		"start mysqldump: fork/exec /opt/tools/mysqldump: permission denied":                                                                                                                      ErrCodeToolMissing,
		"dial tcp 10.0.0.5:3306: connect: connection refused":                                                                                                                                     ErrCodeNetwork,
	} {
		if got := NormalizeErrorCode(errors.New(msg)); got != want {
			t.Errorf("%q -> %s, want %s", msg, got, want)
		}
	}
	if got := NormalizeErrorCode(fmt.Errorf("upload: %w", context.Canceled)); got != ErrCodeCancelled {
		t.Errorf("context.Canceled -> %s", got)
	}
	if got := NormalizeErrorCode(fmt.Errorf("run: %w", context.DeadlineExceeded)); got != ErrCodeTimeout {
		t.Errorf("deadline -> %s", got)
	}
}
