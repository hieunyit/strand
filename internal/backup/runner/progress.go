package runner

import (
	"context"
	"fmt"
	"io"
	"sync/atomic"
	"time"
)

// defaultProgressEvery is how often a running backup logs how much it has read.
const defaultProgressEvery = 30 * time.Second

// progressReader counts the bytes read through it.
type progressReader struct {
	r io.Reader
	n atomic.Int64
}

func (p *progressReader) Read(b []byte) (int, error) {
	n, err := p.r.Read(b)
	p.n.Add(int64(n))
	return n, err
}

// trackProgress logs the bytes read through the returned reader every Env.ProgressEvery until stop is
// called; stop returns the total.
func (e *Env) trackProgress(ctx context.Context, what string, r io.Reader) (io.Reader, func() int64) {
	pr := &progressReader{r: r}
	every := e.ProgressEvery
	if every <= 0 {
		every = defaultProgressEvery
	}
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	start := time.Now()
	go func() {
		defer close(done)
		t := time.NewTicker(every)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				n := pr.n.Load()
				e.logf("progress: %s read from %s in %s (%s/s)", humanBytes(n), what, time.Since(start).Round(time.Second),
					humanBytes(int64(float64(n)/time.Since(start).Seconds())))
			}
		}
	}()
	return pr, func() int64 {
		cancel()
		<-done
		return pr.n.Load()
	}
}

// humanBytes formats a byte count with a binary unit ("1.5 GiB").
func humanBytes(n int64) string {
	const unit = 1024
	if n < unit {
		return fmt.Sprintf("%d B", n)
	}
	div, exp := int64(unit), 0
	for m := n / unit; m >= unit && exp < 5; m /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %ciB", float64(n)/float64(div), "KMGTPE"[exp])
}

// rate is bytes per second over d, formatted.
func rate(n int64, d time.Duration) string {
	if d <= 0 {
		return "-"
	}
	return humanBytes(int64(float64(n)/d.Seconds())) + "/s"
}
