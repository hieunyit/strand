package pipeline

import (
	"context"
	"testing"
)

// While the table metadata loads (minutes for thousands of tables on a far source), `top` reports how
// many tables are done, not just the step name.
func TestStartupStepReportsTableProgress(t *testing.T) {
	p := &Pipeline{}
	p.setStep("loading the source table metadata")
	ctx := withTableProgress(context.Background(), p.stepProgress)
	reportTableProgress(ctx, 120, 340)
	if name, secs := p.startupStep(); name != "loading the source table metadata (120/340 tables)" || secs < 0 {
		t.Fatalf("step = %q %v", name, secs)
	}
	reportTableProgress(context.Background(), 1, 2) // no reporter: nothing happens
	p.setStep("checking the source and target tables")
	if name, _ := p.startupStep(); name != "checking the source and target tables" {
		t.Fatalf("next step = %q", name)
	}
	p.running.Store(true)
	if name, _ := p.startupStep(); name != "" {
		t.Fatalf("running pipeline still reports a startup step %q", name)
	}
}
