// Package memlimit đặt giới hạn bộ nhớ mềm của Go runtime (debug.SetMemoryLimit, tương đương
// GOMEMLIMIT) cho một tiến trình Strand. Không có giới hạn, GC chỉ chạy theo GOGC (heap gấp đôi phần
// còn sống), nên RSS có thể vượt giới hạn container dù dữ liệu thật đang giữ dưới đó. Với giới hạn,
// GC chạy dày hơn khi heap tới gần, đổi lại tốn CPU (Go chặn phần GC ở ~50% CPU) thay vì bị OOM kill.
// Đây không phải trần cứng: dữ liệu còn sống lớn hơn giới hạn vẫn được cấp phát.
package memlimit

import (
	"fmt"
	"math"
	"os"
	"path/filepath"
	"runtime/debug"
	"strconv"
	"strings"
)

// Nguồn của giới hạn đã chọn.
const (
	SourceEnv    = "GOMEMLIMIT"            // biến môi trường, runtime đã tự áp dụng
	SourceSoft   = "resources.memory.soft" // giá trị trong cấu hình
	SourceHard   = "resources.memory.hard" // 90% của hard khi không có soft
	SourceCgroup = "cgroup"                // 70% giới hạn bộ nhớ của cgroup (container, systemd MemoryMax)
	SourceNone   = ""
)

// Các tỉ lệ khi suy ra từ hard hoặc cgroup: chừa chỗ cho phần ngoài heap Go (stack, buffer của
// driver, page cache tính vào cgroup) và, với cgroup, cho các tiến trình khác dùng chung (Compose:
// strand web và mọi pipeline chạy nền trong cùng container).
const (
	hardPercent   = 90
	cgroupPercent = 70
)

// Env trừu tượng hoá môi trường để test.
type Env struct {
	Getenv   func(string) string
	ReadFile func(string) ([]byte, error)
}

// OS là môi trường thật.
var OS = Env{Getenv: os.Getenv, ReadFile: os.ReadFile}

// Choose chọn giới hạn (byte) theo thứ tự: GOMEMLIMIT, soft, 90% hard, 70% cgroup. limit = 0 khi không có
// nguồn nào (hoặc khi GOMEMLIMIT đã đặt: runtime giữ giá trị đó).
func Choose(soft, hard int64, env Env) (limit int64, source string) {
	if v := strings.TrimSpace(env.Getenv("GOMEMLIMIT")); v != "" && !strings.EqualFold(v, "off") {
		return 0, SourceEnv
	}
	switch {
	case soft > 0:
		return soft, SourceSoft
	case hard > 0:
		return hard / 100 * hardPercent, SourceHard
	}
	if c := CgroupLimit(env); c > 0 {
		return c / 100 * cgroupPercent, SourceCgroup
	}
	return 0, SourceNone
}

// Apply chọn và đặt giới hạn. Trả giới hạn hiệu lực (byte, 0 = không có) và nguồn.
func Apply(soft, hard int64, env Env) (int64, string) {
	limit, source := Choose(soft, hard, env)
	if source == SourceEnv {
		return debug.SetMemoryLimit(-1), source
	}
	if limit > 0 {
		debug.SetMemoryLimit(limit)
	}
	return limit, source
}

// CgroupLimit trả giới hạn bộ nhớ (byte) của cgroup chứa tiến trình, 0 nếu không có hoặc không đọc được.
// cgroup v2: memory.max của đường dẫn trong /proc/self/cgroup (dòng "0::/path"), rồi tới gốc
// /sys/fs/cgroup (trong container, namespace cgroup làm gốc là cgroup của container). cgroup v1:
// memory/memory.limit_in_bytes (giá trị cực lớn = không giới hạn).
func CgroupLimit(env Env) int64 {
	var paths []string
	if b, err := env.ReadFile("/proc/self/cgroup"); err == nil {
		for _, line := range strings.Split(string(b), "\n") {
			if rest, ok := strings.CutPrefix(line, "0::"); ok {
				paths = append(paths, filepath.Join("/sys/fs/cgroup", filepath.Clean("/"+rest), "memory.max"))
			}
		}
	}
	paths = append(paths, "/sys/fs/cgroup/memory.max", "/sys/fs/cgroup/memory/memory.limit_in_bytes")
	for _, p := range paths {
		b, err := env.ReadFile(p)
		if err != nil {
			continue
		}
		v := strings.TrimSpace(string(b))
		if v == "max" {
			return 0
		}
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil || n <= 0 || n >= 1<<60 {
			return 0
		}
		return n
	}
	return 0
}

// ParseSize đọc kích thước như "512MiB", "2GiB", "1.5GB", "1048576" (byte). Rỗng = 0.
func ParseSize(s string) (int64, error) {
	t := strings.TrimSpace(s)
	if t == "" {
		return 0, nil
	}
	u := strings.ToUpper(t)
	mult := 1.0
	for _, x := range []struct {
		suf string
		m   float64
	}{{"TIB", 1 << 40}, {"GIB", 1 << 30}, {"MIB", 1 << 20}, {"KIB", 1 << 10},
		{"TB", 1e12}, {"GB", 1e9}, {"MB", 1e6}, {"KB", 1e3}, {"B", 1}} {
		if strings.HasSuffix(u, x.suf) {
			u, mult = strings.TrimSpace(strings.TrimSuffix(u, x.suf)), x.m
			break
		}
	}
	v, err := strconv.ParseFloat(u, 64)
	if err != nil || v < 0 || math.IsInf(v, 0) || math.IsNaN(v) || v*mult >= math.MaxInt64 {
		return 0, fmt.Errorf("invalid size %q (use e.g. 512MiB, 2GiB)", s)
	}
	return int64(v * mult), nil
}
