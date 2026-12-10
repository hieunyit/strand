package pipeline

import (
	"io"
	"log/slog"
	"strings"
	"testing"

	"strand/internal/model"
)

// A full verify counts for post-seed verification only with the token of this run (key tracking on since
// before it began) and when it covered every table of the pipeline.
func TestVerifyFullDoneRequiresTokenAndEveryTable(t *testing.T) {
	a, b := model.TableID{Schema: "app", Table: "a"}, model.TableID{Schema: "app", Table: "b"}
	p := &Pipeline{tables: map[model.TableID]*tableMeta{a: {}, b: {}}, touched: newTouchedKeys(10),
		log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	p.fullVerify.done = make(chan struct{})

	if _, err := p.verifyFullBegin(); err == nil {
		t.Fatal("begin without a pending post-seed verification")
	}
	p.verifying.Store(true)
	p.touched.enable(touchPostSeed, true)
	p.fullVerify.arm()
	tok, err := p.verifyFullBegin()
	if err != nil || tok == "" {
		t.Fatalf("begin: %q %v", tok, err)
	}
	if _, err := p.verifyFullDone("other", []string{"app.a", "app.b"}); err == nil || !strings.Contains(err.Error(), "restarted") {
		t.Fatalf("wrong token: %v", err)
	}
	if _, err := p.verifyFullDone(tok, []string{"app.a"}); err == nil || !strings.Contains(err.Error(), "app.b") {
		t.Fatalf("missing table: %v", err)
	}
	select {
	case <-p.fullVerify.signalled():
		t.Fatal("signalled by a rejected result")
	default:
	}
	if _, err := p.verifyFullDone(tok, []string{"app.a", "app.b", "app.extra"}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-p.fullVerify.signalled():
	default:
		t.Fatal("not signalled")
	}
	if _, err := p.verifyFullDone(tok, []string{"app.a", "app.b"}); err != nil { // idempotent
		t.Fatal(err)
	}
	p.verifying.Store(false)
	if _, err := p.verifyFullDone(tok, []string{"app.a", "app.b"}); err == nil {
		t.Fatal("accepted after post-seed verification ended")
	}
}
