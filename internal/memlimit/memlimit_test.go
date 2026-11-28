package memlimit

import (
	"errors"
	"io/fs"
	"runtime/debug"
	"testing"
)

func fakeEnv(env map[string]string, files map[string]string) Env {
	return Env{
		Getenv: func(k string) string { return env[k] },
		ReadFile: func(p string) ([]byte, error) {
			if v, ok := files[p]; ok {
				return []byte(v), nil
			}
			return nil, fs.ErrNotExist
		},
	}
}

func TestChooseOrder(t *testing.T) {
	cg := map[string]string{"/proc/self/cgroup": "0::/system.slice/strand.service\n",
		"/sys/fs/cgroup/system.slice/strand.service/memory.max": "2147483648\n"}
	for _, tc := range []struct {
		name       string
		soft, hard int64
		env        map[string]string
		files      map[string]string
		want       int64
		src        string
	}{
		{"env wins", 1 << 30, 2 << 30, map[string]string{"GOMEMLIMIT": "800MiB"}, cg, 0, SourceEnv},
		{"env off is ignored", 1 << 30, 0, map[string]string{"GOMEMLIMIT": "off"}, nil, 1 << 30, SourceSoft},
		{"soft", 1 << 30, 2 << 30, nil, cg, 1 << 30, SourceSoft},
		{"hard without soft", 0, 2 << 30, nil, cg, (2 << 30) / 100 * 90, SourceHard},
		{"cgroup v2 of the process", 0, 0, nil, cg, (2 << 30) / 100 * 70, SourceCgroup},
		{"cgroup v2 root (container)", 0, 0, nil, map[string]string{"/proc/self/cgroup": "0::/\n", "/sys/fs/cgroup/memory.max": "1073741824"}, (1 << 30) / 100 * 70, SourceCgroup},
		{"cgroup v2 unlimited", 0, 0, nil, map[string]string{"/proc/self/cgroup": "0::/\n", "/sys/fs/cgroup/memory.max": "max\n"}, 0, SourceNone},
		{"cgroup v1", 0, 0, nil, map[string]string{"/sys/fs/cgroup/memory/memory.limit_in_bytes": "1073741824\n"}, (1 << 30) / 100 * 70, SourceCgroup},
		{"cgroup v1 unlimited", 0, 0, nil, map[string]string{"/sys/fs/cgroup/memory/memory.limit_in_bytes": "9223372036854771712\n"}, 0, SourceNone},
		{"nothing", 0, 0, nil, nil, 0, SourceNone},
	} {
		got, src := Choose(tc.soft, tc.hard, fakeEnv(tc.env, tc.files))
		if got != tc.want || src != tc.src {
			t.Errorf("%s: Choose = %d, %q; want %d, %q", tc.name, got, src, tc.want, tc.src)
		}
	}
}

func TestApplySetsTheRuntimeLimit(t *testing.T) {
	prev := debug.SetMemoryLimit(-1)
	defer debug.SetMemoryLimit(prev)
	lim, src := Apply(300<<20, 0, fakeEnv(nil, nil))
	if lim != 300<<20 || src != SourceSoft {
		t.Fatalf("Apply = %d, %q", lim, src)
	}
	if got := debug.SetMemoryLimit(-1); got != 300<<20 {
		t.Fatalf("runtime memory limit = %d, want %d", got, 300<<20)
	}
}

func TestParseSize(t *testing.T) {
	for in, want := range map[string]int64{"": 0, "512MiB": 512 << 20, "2GiB": 2 << 30, " 1.5 GiB ": 3 << 29,
		"1GB": 1e9, "100MB": 100e6, "4096": 4096, "64kib": 64 << 10, "10B": 10} {
		got, err := ParseSize(in)
		if err != nil || got != want {
			t.Errorf("ParseSize(%q) = %d, %v; want %d", in, got, err, want)
		}
	}
	for _, in := range []string{"lots", "-1GiB", "1XB", "GiB", "1e30GiB"} {
		if _, err := ParseSize(in); err == nil || errors.Is(err, fs.ErrNotExist) {
			t.Errorf("ParseSize(%q) accepted", in)
		}
	}
}
