package backup

import (
	"bytes"
	"context"
	"fmt"
	"sync"
	"time"
)

// Run log size limits: the first RunLogHead bytes and the last RunLogTail bytes are kept, what lies between
// them is replaced by a line saying how much was left out.
const (
	RunLogHead = 64 << 10
	RunLogTail = 192 << 10
)

// RunLog collects the step-by-step log of one backup run (stored with the run in backup_runs.log). Every
// line gets a UTC timestamp. It is safe for concurrent use: the native tool's stderr and the runner write
// to it at the same time.
type RunLog struct {
	mu      sync.Mutex
	head    bytes.Buffer
	tail    []byte
	omitted int64
	partial []byte // an unterminated line, completed by the next write
	changed bool
	now     func() time.Time
}

// NewRunLog returns an empty run log.
func NewRunLog() *RunLog { return &RunLog{now: time.Now} }

// Write appends p, line by line.
func (l *RunLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	data := append(l.partial, p...)
	l.partial = nil
	for len(data) > 0 {
		i := bytes.IndexByte(data, '\n')
		if i < 0 {
			l.partial = append([]byte(nil), data...)
			break
		}
		l.appendLine(data[:i])
		data = data[i+1:]
	}
	return len(p), nil
}

// Printf appends one formatted line.
func (l *RunLog) Printf(format string, args ...any) {
	if l == nil {
		return
	}
	_, _ = l.Write([]byte(fmt.Sprintf(format, args...) + "\n"))
}

func (l *RunLog) appendLine(line []byte) {
	line = bytes.TrimRight(line, "\r")
	stamped := make([]byte, 0, len(line)+24)
	stamped = append(stamped, l.now().UTC().Format("2006-01-02 15:04:05.000")...)
	stamped = append(stamped, ' ')
	stamped = append(stamped, line...)
	stamped = append(stamped, '\n')
	l.changed = true
	if l.omitted == 0 && l.head.Len()+len(stamped) <= RunLogHead {
		l.head.Write(stamped)
		return
	}
	l.tail = append(l.tail, stamped...)
	if over := len(l.tail) - RunLogTail; over > 0 {
		// Drop whole lines from the front of the tail.
		cut := over
		if j := bytes.IndexByte(l.tail[over:], '\n'); j >= 0 {
			cut = over + j + 1
		}
		l.omitted += int64(cut)
		l.tail = append([]byte(nil), l.tail[cut:]...)
	}
}

// String returns the log (an unterminated last line included).
func (l *RunLog) String() string {
	if l == nil {
		return ""
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	var b bytes.Buffer
	b.Write(l.head.Bytes())
	if l.omitted > 0 {
		fmt.Fprintf(&b, "... %d bytes of log left out ...\n", l.omitted)
	}
	b.Write(l.tail)
	b.Write(l.partial)
	return b.String()
}

// takeChanged reports whether lines were added since the last call.
func (l *RunLog) takeChanged() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	c := l.changed
	l.changed = false
	return c
}

// Persist calls save with the log every interval while lines are added, until ctx ends; the caller saves
// the final log itself.
func (l *RunLog) Persist(ctx context.Context, interval time.Duration, save func(context.Context, string)) {
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if l.takeChanged() {
				save(ctx, l.String())
			}
		}
	}
}

type runLogKey struct{}

// ContextWithRunLog returns a context carrying l.
func ContextWithRunLog(ctx context.Context, l *RunLog) context.Context {
	return context.WithValue(ctx, runLogKey{}, l)
}

// RunLogFrom returns the run log of ctx, or nil.
func RunLogFrom(ctx context.Context) *RunLog {
	l, _ := ctx.Value(runLogKey{}).(*RunLog)
	return l
}
