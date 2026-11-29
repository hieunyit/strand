package web

import (
	"math"
	"os"
	"regexp"
	"strconv"
	"strings"
	"testing"
)

// WCAG 2.2 AA contrast of the console palette, light and dark: text 4.5:1 (1.4.3), form field outlines
// 3:1 (1.4.11). Form fields used --tt-border-strong (1.5:1 light, 2.0:1 dark), too faint to find the field.
func TestPaletteContrastWCAG(t *testing.T) {
	b, err := os.ReadFile("static/app.css")
	if err != nil {
		t.Fatal(err)
	}
	css := string(b)
	tokRE := regexp.MustCompile(`--(tt-[a-z0-9-]+):\s*([^;]+);`)
	parse := func(block string, into map[string]string) {
		for _, m := range tokRE.FindAllStringSubmatch(block, -1) {
			into[m[1]] = strings.TrimSpace(m[2])
		}
	}
	section := func(start, end string) string {
		i := strings.Index(css, start)
		j := strings.Index(css[i+1:], end)
		if i < 0 || j < 0 {
			t.Fatalf("app.css: block %q not found", start)
		}
		return css[i : i+1+j]
	}
	light := map[string]string{}
	parse(section(":root {", "@media (prefers-color-scheme: dark)"), light)
	dark := map[string]string{}
	for k, v := range light {
		dark[k] = v
	}
	parse(section(`:root[data-theme="dark"] {`, `:root[data-theme="light"]`), dark)

	pairs := []struct {
		fg, bg string
		min    float64
	}{
		{"tt-text", "tt-bg", 4.5}, {"tt-text", "tt-surface", 4.5}, {"tt-text-2", "tt-surface", 4.5},
		{"tt-text-3", "tt-surface", 4.5}, {"tt-text-3", "tt-subtle", 4.5}, {"tt-text-3", "tt-bg", 4.5},
		{"tt-accent", "tt-surface", 4.5}, {"tt-accent", "tt-bg", 4.5}, {"tt-accent", "tt-accent-subtle", 4.5},
		{"tt-on-accent", "tt-accent-solid", 4.5}, {"tt-on-accent", "tt-accent-solid-hover", 4.5},
		{"tt-success", "tt-success-bg", 4.5}, {"tt-warning", "tt-warning-bg", 4.5}, {"tt-danger", "tt-danger-bg", 4.5},
		{"tt-info", "tt-info-bg", 4.5}, {"tt-neutral", "tt-neutral-bg", 4.5},
		{"tt-nav-text", "tt-nav-bg", 4.5}, {"tt-nav-muted", "tt-nav-bg", 4.5}, {"tt-nav-accent", "tt-nav-active-bg", 4.5},
		{"tt-text", "tt-code-bg", 4.5},
		{"tt-border-input", "tt-surface", 3}, {"tt-border-input", "tt-bg", 3}, {"tt-border-input", "tt-subtle", 3},
	}
	for name, pal := range map[string]map[string]string{"light": light, "dark": dark} {
		surface := mustColor(t, pal["tt-surface"], [3]float64{})
		for _, p := range pairs {
			fv, bv := pal[p.fg], pal[p.bg]
			if fv == "" || bv == "" {
				t.Fatalf("%s: token --%s or --%s missing", name, p.fg, p.bg)
			}
			bg := mustColor(t, bv, surface) // translucent backgrounds sit on the surface
			fg := mustColor(t, fv, bg)
			if r := contrastRatio(fg, bg); r < p.min {
				t.Errorf("%s: --%s on --%s = %.2f:1, want >= %.1f:1", name, p.fg, p.bg, r, p.min)
			}
		}
	}
	// Form fields must use the input outline token.
	if !strings.Contains(css, "border: 1px solid var(--line-input); border-radius: var(--r-md); max-width: 100%;") {
		t.Error("text inputs and selects do not use --line-input")
	}
	if !strings.Contains(css, "@media (forced-colors: active)") {
		t.Error("no focus outline for forced-colours mode (inputs remove the outline and box-shadow is dropped there)")
	}
}

var rgbaRE = regexp.MustCompile(`^rgba\(\s*([\d.]+),\s*([\d.]+),\s*([\d.]+),\s*([\d.]+)\s*\)$`)

// mustColor parses #rgb, #rrggbb or rgba(); a translucent colour is composited over under.
func mustColor(t *testing.T, v string, under [3]float64) [3]float64 {
	t.Helper()
	if strings.HasPrefix(v, "#") {
		h := v[1:]
		if len(h) == 3 {
			h = string([]byte{h[0], h[0], h[1], h[1], h[2], h[2]})
		}
		var c [3]float64
		for i := range c {
			n, err := strconv.ParseUint(h[2*i:2*i+2], 16, 8)
			if err != nil {
				t.Fatalf("colour %q: %v", v, err)
			}
			c[i] = float64(n)
		}
		return c
	}
	m := rgbaRE.FindStringSubmatch(v)
	if m == nil {
		t.Fatalf("unsupported colour %q", v)
	}
	a, _ := strconv.ParseFloat(m[4], 64)
	var c [3]float64
	for i := range c {
		x, _ := strconv.ParseFloat(m[i+1], 64)
		c[i] = a*x + (1-a)*under[i]
	}
	return c
}

func contrastRatio(a, b [3]float64) float64 {
	lum := func(c [3]float64) float64 {
		var l [3]float64
		for i, x := range c {
			x /= 255
			if x <= 0.03928 {
				l[i] = x / 12.92
			} else {
				l[i] = math.Pow((x+0.055)/1.055, 2.4)
			}
		}
		return 0.2126*l[0] + 0.7152*l[1] + 0.0722*l[2]
	}
	la, lb := lum(a), lum(b)
	return (math.Max(la, lb) + 0.05) / (math.Min(la, lb) + 0.05)
}
