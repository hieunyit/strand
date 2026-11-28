package web

import (
	"os"
	"regexp"
	"strings"
	"testing"
)

// The magnifier of .searchbox sits over the start of the input. The generic input[type=search] rule (same
// specificity as ".searchbox input", declared later) reset the padding to 10px, so the icon covered the
// text. The room for the icon must come from a selector that outranks it.
func TestSearchboxInputLeavesRoomForTheIcon(t *testing.T) {
	b, err := os.ReadFile("static/app.css")
	if err != nil {
		t.Fatal(err)
	}
	css := string(b)
	rule := regexp.MustCompile(`(?m)^([^{}]*\.searchbox input\[type=search\][^{}]*)\{([^}]*)\}`).FindStringSubmatch(css)
	if rule == nil || !regexp.MustCompile(`padding-left:\s*3\d+px`).MatchString(rule[2]) {
		t.Fatalf("no .searchbox input[type=search] rule with room for the icon (got %q)", rule)
	}
	if strings.Contains(css, ".searchbox input { padding-left") {
		t.Fatal(".searchbox input sets the padding with the same specificity as input[type=search], which overrides it")
	}
}
