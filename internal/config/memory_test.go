package config_test

import (
	"fmt"
	"strings"
	"testing"

	"strand/internal/config"
)

// resources.memory: soft thành giới hạn bộ nhớ của Go (memlimit), nên không còn cảnh báo "chưa thi hành";
// hard (không có gì giết tiến trình ở mức này) vẫn được cảnh báo. Giá trị sai bị từ chối khi nạp.
func TestResourcesMemoryParsedAndValidated(t *testing.T) {
	const line = "memory: { soft: 1GiB, hard: 2GiB }"
	if !strings.Contains(sampleSpecYAML, line) {
		t.Fatalf("sample config lost %q", line)
	}
	withMemory := func(m string) string { return strings.Replace(sampleSpecYAML, line, "memory: "+m, 1) }

	cfg := mustLoad(t, sampleSpecYAML)
	soft, hard, err := cfg.Resources.Memory.Bytes()
	if err != nil || soft != 1<<30 || hard != 2<<30 {
		t.Fatalf("Bytes = %d, %d, %v", soft, hard, err)
	}

	cfg = mustLoad(t, withMemory("{ soft: 768MiB }"))
	if keys := fmt.Sprint(cfg.UnimplementedKeys()); strings.Contains(keys, "resources.memory") {
		t.Errorf("resources.memory.soft is enforced but still warned: %s", keys)
	}

	for m, want := range map[string]string{
		"{ soft: lots }":             "resources.memory.soft",
		"{ hard: 2XB }":              "resources.memory.hard",
		"{ soft: 3GiB, hard: 2GiB }": "larger than resources.memory.hard",
	} {
		_, err := config.LoadYAMLStrict([]byte(withMemory(m)))
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("memory %s: err = %v, want it to mention %q", m, err, want)
		}
	}
}
