package main

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// The regression and race stages used -run patterns (SnapshotCompletion, Completion) that matched no test:
// the completion tests are named TestPGSnapshotCompletion*, so those stages passed without running them.
// Every alternative of every -run pattern must name at least one test in the stage's packages.
func TestStageRunPatternsMatchTests(t *testing.T) {
	root, err := filepath.Abs("../../..")
	if err != nil {
		t.Fatal(err)
	}
	r := NewRunner(Config{GoBinary: "go", Seed: 1, RunStress15: true, ToastIterations: 1})
	decl := regexp.MustCompile(`(?m)^func (Test\w+)\(t \*testing\.T\)`)
	group := regexp.MustCompile(`^\^Test\((.+)\)(\$?)$`)
	for _, st := range r.planStages() {
		pattern := ""
		var pkgs []string
		for i, a := range st.cmd {
			if a == "-run" && i+1 < len(st.cmd) {
				pattern = st.cmd[i+1]
			}
			if strings.HasPrefix(a, "./") {
				pkgs = append(pkgs, strings.TrimSuffix(a, "/..."))
			}
		}
		if pattern == "" {
			continue
		}
		var names []string
		for _, pkg := range pkgs {
			_ = filepath.Walk(filepath.Join(root, pkg), func(path string, info os.FileInfo, err error) error {
				if err != nil || info.IsDir() || !strings.HasSuffix(path, "_test.go") {
					return nil
				}
				b, err := os.ReadFile(path)
				if err != nil {
					return err
				}
				for _, m := range decl.FindAllStringSubmatch(string(b), -1) {
					names = append(names, m[1])
				}
				return nil
			})
		}
		alts := []string{pattern}
		if m := group.FindStringSubmatch(pattern); m != nil {
			alts = nil
			for _, a := range strings.Split(m[1], "|") {
				alts = append(alts, "^Test"+a+m[2])
			}
		}
		for _, a := range alts {
			re := regexp.MustCompile(a)
			found := false
			for _, n := range names {
				if re.MatchString(n) {
					found = true
					break
				}
			}
			if !found {
				t.Errorf("stage %q: -run %s: %s matches no test in %v", st.name, pattern, a, pkgs)
			}
		}
	}
}
