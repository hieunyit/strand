package e2e

import (
	"context"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"strand/internal/admin"
)

// The admin socket used to open only after the pipeline had connected to both databases, taken its
// lock and loaded every table's metadata. Until then the console showed the running process as
// "unreachable", with no hint of what it was doing. The socket now opens first: `top` answers
// "starting" with the current step while the target does not answer.
func TestG1_E2E_AdminSocketAnswersDuringStartup(t *testing.T) {
	src := startMySQL(t, mysqlImage("source"), "src", 1, nil)
	src.exec(t, "CREATE DATABASE IF NOT EXISTS app", "CREATE TABLE app.t (id BIGINT PRIMARY KEY)")

	// A target that accepts connections and never answers: startup waits on the pipeline lock.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var held []net.Conn
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			held = append(held, c)
			mu.Unlock()
		}
	}()
	release := func() {
		_ = ln.Close()
		mu.Lock()
		for _, c := range held {
			_ = c.Close()
		}
		mu.Unlock()
	}
	defer release()

	cfg := strandCfg{Name: "e2e-startup-socket", SourceDSN: src.RootDSN, TargetDSN: "root:x@tcp(" + ln.Addr().String() + ")/strand",
		Include: []string{"app.*"}, Dir: testDir(t)}
	p := startStrand(t, cfg.write(t))
	defer func() {
		if !p.exited() {
			p.kill9()
		}
	}()
	var top *admin.TopInfo
	deadline := time.Now().Add(time.Minute)
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		top, err = admin.NewClient(cfg.Socket).Top(ctx)
		cancel()
		if err == nil && top.StartupStep == "taking the pipeline lock on the target" {
			break
		}
		if p.exited() {
			t.Fatalf("strand exited (code %d)\n%s", p.exitCode(), p.tail())
		}
		if time.Now().After(deadline) {
			t.Fatalf("top during startup: %+v, err %v\n%s", top, err, p.tail())
		}
		time.Sleep(300 * time.Millisecond)
	}
	if top.State != "starting" || top.StartupSeconds < 0 {
		t.Fatalf("top during startup = %+v", top)
	}
	// The other observe commands answer too, without data that does not exist yet.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if st, err := admin.NewClient(cfg.Socket).Status(ctx); err != nil || st.State != "starting" || st.Epoch != 0 {
		t.Fatalf("status during startup = %+v, err %v", st, err)
	}
	if _, err := admin.NewClient(cfg.Socket).CheckpointShow(ctx); err == nil || !strings.Contains(err.Error(), "starting") {
		t.Fatalf("checkpoint show during startup: %v", err)
	}
	p.kill9()
}

// A second instance of a running pipeline with the same admin socket path still refuses with exit 4
// pipeline_locked (the lock decides, not the socket), and leaves the first instance's socket alone.
func TestG1_E2E_SecondInstanceSameSocketLocked(t *testing.T) {
	src, dst := newPair(t)
	cfgA := strandCfg{Name: "e2e-same-socket", SourceDSN: src.RootDSN, TargetDSN: dst.RootDSN + "strand",
		Include: []string{"app.*"}, Exclude: []string{"app.ignored"}, Dir: testDir(t)}
	a := startStrand(t, cfgA.write(t))
	defer func() {
		if !a.exited() {
			a.kill9()
		}
	}()
	waitSynced(t, &cfgA, a, 3*time.Minute)
	cfgB := cfgA
	cfgB.Dir = testDir(t) // same Socket
	b := startStrand(t, cfgB.write(t))
	select {
	case <-b.done:
	case <-time.After(60 * time.Second):
		b.kill9()
		t.Fatal("second instance did not refuse to start")
	}
	if code := b.exitCode(); code != 4 || !strings.Contains(b.output.String(), "pipeline_locked") {
		t.Fatalf("second instance: exit %d, want 4 pipeline_locked\n%s", code, b.tail())
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if top, err := admin.NewClient(cfgA.Socket).Top(ctx); err != nil || top.State != "synced" {
		t.Fatalf("first instance socket after the refused start: %+v, err %v", top, err)
	}
}
