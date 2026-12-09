package web

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net"
	"net/http"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"

	"strand/internal/sshprofile"
)

// Tuning: các khóa điều chỉnh tốc độ/an toàn của snapshot, sửa qua Web UI/API. Chỉ gồm khóa ĐÃ có tác dụng
// (USAGE §6.2); khóa chỉ được nhận mà chưa dùng (§6.3) cố ý không đưa vào.
// Lưu bằng cách sửa node YAML tại chỗ (giữ comment và khóa khác) rồi đi qua saveConfigContent
// (validate -> sao lưu -> ghi nguyên tử).

type tuningKind int

const (
	kInt tuningKind = iota
	kChunk
	kWindows
	kEnum
	kDuration
	kRatio
	kText // one-line string, checked against Pattern
	kList // list of strings (YAML sequence), each checked against Pattern
	kBool
	kMap      // mapping of strings, one "key = value" per line (Pattern: keys, ValuePattern: values)
	kPerTable // bootstrap.per_table: one "table = logical|seed" per line; other keys of an entry are kept
	kTunnel   // ssh_tunnel of a side: a saved SSH host profile (Tunnels page), or none
	kMongoDBs // MongoDB source databases: database (one) or databases (several)
)

// Sections of the Settings form (Config tab), in display order.
const (
	secSource  = "Source"
	secTarget  = "Target"
	secTables  = "Tables"
	secInitial = "Initial copy"
	secVerify  = "Verification"
	secSpeed   = "Speed & safety"
	secLogging = "Logging"
)

var settingSections = []string{secSource, secTarget, secTables, secInitial, secVerify, secSpeed, secLogging}

type tuningDef struct {
	Key     string
	Path    []string
	Kind    tuningKind
	Label   string
	Help    string
	Default string // hiển thị khi khóa vắng
	Options []string
	Min     int
	Max     int
	// Mongo: khóa của pipeline kind mongodb (mục mongodb:); khóa khác chỉ dành cho pipeline SQL.
	Mongo bool
	// Both: khóa dùng cho cả pipeline SQL và MongoDB (bỏ qua Mongo).
	Both bool
	// Section of the Settings form (default: Speed & safety).
	Section string
	// When: the key applies to this config only (e.g. MySQL source with host fields); nil = always.
	When func(root *yaml.Node) bool
	// Pattern (kText, kList items) and what it means, for the error message.
	Pattern     *regexp.Regexp
	PatternHelp string
	// ValuePattern / ValueHelp check the values of a kMap.
	ValuePattern *regexp.Regexp
	ValueHelp    string
	// Required: an empty value is refused instead of removing the key.
	Required bool
	// MinDur/MaxDur bound a kDuration (default 1ms..24h).
	MinDur, MaxDur time.Duration
}

// forKind: khóa có trên Tuning card của loại pipeline này.
func (d tuningDef) forKind(mongo bool) bool { return d.Both || d.Mongo == mongo }

// appliesTo: the key is shown and accepted for this config.
func (d tuningDef) appliesTo(root *yaml.Node) bool {
	if !d.forKind(mongoConfig(root)) {
		return false
	}
	return d.When == nil || root == nil || d.When(root)
}

func (d tuningDef) section() string {
	if d.Section == "" {
		return secSpeed
	}
	return d.Section
}

func kindOf(root *yaml.Node, side string) string {
	if n := lookupPath(root, []string{side, "kind"}); n != nil {
		return strings.ToLower(nodeText(n))
	}
	return ""
}

// fieldConn: the side is MySQL with host/port fields (the wizard's form), not a connection string.
func fieldConn(side string) func(*yaml.Node) bool {
	return func(root *yaml.Node) bool {
		if kindOf(root, side) != "mysql" {
			return false
		}
		for _, k := range []string{"dsn", "dsn_env"} {
			if n := lookupPath(root, []string{side, k}); n != nil && nodeText(n) != "" {
				return false
			}
		}
		return true
	}
}

func sqlTarget(root *yaml.Node) bool {
	k := kindOf(root, "target")
	return k == "mysql" || k == "postgres"
}

func mysqlToMySQL(root *yaml.Node) bool {
	return kindOf(root, "source") == "mysql" && kindOf(root, "target") == "mysql"
}

// tunnelSide: the side's kind can connect through an SSH tunnel.
func tunnelSide(side string) func(*yaml.Node) bool {
	return func(root *yaml.Node) bool {
		switch kindOf(root, side) {
		case "mysql", "mariadb", "postgres", "postgresql", "pg", "mongodb":
			return true
		}
		return false
	}
}

func mysqlToPG(root *yaml.Node) bool {
	return kindOf(root, "source") == "mysql" && kindOf(root, "target") == "postgres"
}

var (
	// A host name or IPv4 address (no port: that is its own field); a bare IPv6 address is checked apart.
	hostRE = regexp.MustCompile(`^[A-Za-z0-9._-]{1,255}$`)
	// No ':', '@', '/', '?' either: the driver would split the user name into user and password or host.
	userRE     = regexp.MustCompile(`^[^\s"'\\:@/?]{1,128}$`)
	dbNameRE   = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)
	tablePatRE = regexp.MustCompile(`^[^\s,"'\\]{1,256}$`)
	oneLineRE  = regexp.MustCompile(`^[^\r\n"\\]{1,1000}$`)
	// One table, schema.table, without wildcards (tables.rename, bootstrap.per_table).
	tableNameRE = regexp.MustCompile(`^[^\s.,"'\\*?=]{1,64}\.[^\s,"'\\*?=]{1,64}$`)
	// A MongoDB database name.
	mongoDBRE = regexp.MustCompile(`^[^\s/\\."$*<>:|?=,]{1,63}$`)
)

var tuningDefs = []tuningDef{
	// --- Source / Target (MySQL with host fields; a connection string lives in the credentials) ---
	{Key: "source_host", Path: []string{"source", "host"}, Kind: kText, Section: secSource, When: fieldConn("source"), Required: true,
		Pattern: hostRE, PatternHelp: "a host name or IP address, without a port", Label: "Host", Help: "Source server address."},
	{Key: "source_port", Path: []string{"source", "port"}, Kind: kInt, Min: 1, Max: 65535, Default: "3306", Section: secSource, When: fieldConn("source"),
		Label: "Port", Help: "Source server port."},
	{Key: "source_user", Path: []string{"source", "user"}, Kind: kText, Section: secSource, When: fieldConn("source"), Required: true,
		Pattern: userRE, PatternHelp: "a user name without spaces, quotes or : @ / ?", Label: "User", Help: "Replication user. Its password is in Pipeline credentials below."},
	{Key: "source_tls", Path: []string{"source", "tls"}, Kind: kEnum, Options: []string{"skip-verify", "true"}, Default: "no TLS", Section: secSource, When: fieldConn("source"),
		Label: "TLS", Help: "skip-verify = encrypt without checking the certificate; true = encrypt and verify the certificate and host name."},
	{Key: "server_id", Path: []string{"source", "server_id"}, Kind: kInt, Min: 1, Max: 4294967295, Default: "automatic", Section: secSource, When: func(r *yaml.Node) bool { return kindOf(r, "source") == "mysql" },
		Label: "Replica server ID", Help: "Server ID Strand uses to read the binlog; unique among the source's replicas."},
	{Key: "target_host", Path: []string{"target", "host"}, Kind: kText, Section: secTarget, When: fieldConn("target"), Required: true,
		Pattern: hostRE, PatternHelp: "a host name or IP address, without a port", Label: "Host", Help: "Target server address."},
	{Key: "target_port", Path: []string{"target", "port"}, Kind: kInt, Min: 1, Max: 65535, Default: "3306", Section: secTarget, When: fieldConn("target"),
		Label: "Port", Help: "Target server port."},
	{Key: "target_user", Path: []string{"target", "user"}, Kind: kText, Section: secTarget, When: fieldConn("target"), Required: true,
		Pattern: userRE, PatternHelp: "a user name without spaces, quotes or : @ / ?", Label: "User", Help: "Target user. Its password is in Pipeline credentials below."},
	{Key: "target_tls", Path: []string{"target", "tls"}, Kind: kEnum, Options: []string{"skip-verify", "true"}, Default: "no TLS", Section: secTarget, When: fieldConn("target"),
		Label: "TLS", Help: "skip-verify = encrypt without checking the certificate; true = encrypt and verify the certificate and host name."},
	{Key: "target_database", Path: []string{"target", "database"}, Kind: kText, Section: secTarget, When: fieldConn("target"), Default: "strand",
		Pattern: dbNameRE, PatternHelp: "a database name (letters, digits, _ -)", Label: "Metadata database", Help: "Database on the target that holds Strand's checkpoint tables (_strand_*). It must exist."},
	{Key: "commit_order", Path: []string{"target", "commit_order"}, Kind: kEnum, Options: []string{"relaxed", "strict"}, Default: "relaxed", Section: secTarget, When: sqlTarget,
		Label: "Commit order", Help: "relaxed = parallel apply, order kept per row; strict = the source's commit order."},
	{Key: "source_ssh_tunnel", Path: []string{"source", "ssh_tunnel"}, Kind: kTunnel, Section: secSource, Both: true, When: tunnelSide("source"), Default: "none (direct connection)",
		Label: "SSH tunnel", Help: "Connect to the source through a saved SSH host (Tunnels page)."},
	{Key: "target_ssh_tunnel", Path: []string{"target", "ssh_tunnel"}, Kind: kTunnel, Section: secTarget, Both: true, When: tunnelSide("target"), Default: "none (direct connection)",
		Label: "SSH tunnel", Help: "Connect to the target through a saved SSH host (Tunnels page)."},
	{Key: "source_databases", Path: []string{"source", "databases"}, Kind: kMongoDBs, Section: secSource, Mongo: true, Required: true,
		Pattern: mongoDBRE, PatternHelp: "a MongoDB database name", Label: "Databases",
		Help: "Source databases to copy, comma-separated. Include must select collections of each of them (for example app.*)."},
	{Key: "mongo_target_database", Path: []string{"target", "database"}, Kind: kText, Section: secTarget, Mongo: true, Default: "same as the source",
		Pattern: mongoDBRE, PatternHelp: "a MongoDB database name", Label: "Target database",
		Help: "With one source database: the database it is copied into. Leave empty with several source databases."},
	{Key: "target_databases", Path: []string{"target", "databases"}, Kind: kMap, Section: secTarget, Mongo: true, Default: "each keeps its name",
		Pattern: mongoDBRE, PatternHelp: "a MongoDB database name", ValuePattern: mongoDBRE, ValueHelp: "a MongoDB database name",
		Label: "Target database per source database", Help: "One per line: source = target, for example app = app_copy. A database not listed keeps its name."},
	// --- Tables ---
	{Key: "include", Path: []string{"tables", "include"}, Kind: kList, Section: secTables, Required: true, Both: true,
		Pattern: tablePatRE, PatternHelp: "patterns like db.table, db.* or db.log_*", Label: "Include", Help: "Tables to replicate, comma-separated: db.table, db.* or db.prefix_*."},
	{Key: "exclude", Path: []string{"tables", "exclude"}, Kind: kList, Section: secTables, Both: true, Default: "none",
		Pattern: tablePatRE, PatternHelp: "patterns like db.table, db.* or db.log_*", Label: "Exclude", Help: "Tables to leave out, same patterns."},
	{Key: "keyless", Path: []string{"tables", "keyless"}, Kind: kEnum, Options: []string{"full_row"}, Default: "off (key required)", Section: secTables, When: sqlTarget,
		Label: "Tables without a usable key", Help: "full_row = replicate them by matching every column (their first copy must come from auto-seed or a seed)."},
	{Key: "keyless_allow_float", Path: []string{"tables", "keyless_allow_float"}, Kind: kBool, Default: "false", Section: secTables, When: sqlTarget,
		Label: "Allow FLOAT/DOUBLE in keyless tables", Help: "Floating-point columns may not compare equal; refused unless enabled."},
	{Key: "zero_date", Path: []string{"tables", "zero_date"}, Kind: kEnum, Options: []string{"reject", "set_null", "epoch"}, Default: "reject", Section: secTables, When: mysqlToPG,
		Label: "MySQL zero dates", Help: "reject = stop; set_null = write NULL (nullable columns); epoch = write 1970-01-01."},
	{Key: "rename", Path: []string{"tables", "rename"}, Kind: kMap, Section: secTables, When: sqlTarget, Default: "none",
		Pattern: tableNameRE, PatternHelp: "a table as schema.table", ValuePattern: tableNameRE, ValueHelp: "a table as schema.table",
		Label: "Rename tables on the target", Help: "One per line: source table = target table, for example app.orders = sales.orders. Each target table must come from one source table."},
	// --- Initial copy ---
	{Key: "bootstrap_default", Path: []string{"bootstrap", "default"}, Kind: kEnum, Options: []string{"logical", "start_at", "seed"}, Default: "logical", Section: secInitial, When: sqlTarget,
		Label: "Initial copy", Help: "logical = Strand copies the tables; start_at = the target already holds a copy taken at Start position; seed = from a seed manifest."},
	{Key: "start_at", Path: []string{"bootstrap", "start_at"}, Kind: kText, Section: secInitial, When: sqlTarget, Default: "none",
		Pattern: oneLineRE, PatternHelp: "a binlog position (file:position), a GTID set or a PostgreSQL LSN", Label: "Start position", Help: "With Initial copy = start_at: where the restored copy was taken (file:position, GTID set or LSN)."},
	{Key: "auto_seed", Path: []string{"bootstrap", "auto_seed"}, Kind: kBool, Default: "false", Section: secInitial, When: mysqlToMySQL,
		Label: "Automatically copy tables without a key", Help: "Copies tables without a usable key and their foreign-key groups in one consistent snapshot (needs Tables without a usable key = full_row, empty target tables, RELOAD on a MySQL source)."},
	{Key: "create_schema", Path: []string{"bootstrap", "create_schema"}, Kind: kEnum, Options: []string{"auto", "off"}, Default: "auto", Section: secInitial, When: sqlTarget,
		Label: "Create missing target tables", Help: "auto = create databases and tables missing on the target; off = they must exist."},
	{Key: "chunk_timeout", Path: []string{"bootstrap", "logical", "chunk_timeout"}, Kind: kDuration, Default: "5s", Section: secInitial, When: sqlTarget,
		MinDur: 100 * time.Millisecond, MaxDur: time.Hour,
		Label: "Chunk read timeout", Help: "Longest a single snapshot read may take before Strand reads a smaller part, for example 30s for a slow source."},
	{Key: "per_table", Path: []string{"bootstrap", "per_table"}, Kind: kPerTable, Section: secInitial, When: sqlTarget, Default: "none",
		Pattern: tableNameRE, PatternHelp: "a table as schema.table", Label: "Initial copy per table",
		Help: "One per line: table = logical or table = seed, for example app.big = seed. Read by strand plan (per-table estimate); a seed's other settings in the file are kept."},
	// --- Verification ---
	{Key: "verify_delta", Path: []string{"verify", "delta"}, Kind: kEnum, Options: []string{"on", "off"}, Default: "off", Section: secVerify, When: mysqlToMySQL,
		Label: "Verify changed rows", Help: "on = keep the keys CDC changes so strand verify --mode delta can compare them with the source."},
	{Key: "post_seed_window", Path: []string{"verify", "post_seed_window"}, Kind: kDuration, Default: "30m", Section: secVerify, When: sqlTarget,
		MinDur: time.Minute, MaxDur: 7 * 24 * time.Hour,
		Label: "Verification window after a seed", Help: "After a seed or a start position: every key CDC changes during this time is verified, for example 30m."},
	// --- Logging ---
	{Key: "log_level", Path: []string{"observability", "log", "level"}, Kind: kEnum, Options: []string{"debug", "info", "warn", "error"}, Default: "info", Section: secLogging, Both: true,
		Label: "Log level", Help: "Takes effect after a restart."},
	{Key: "iops_soft", Path: []string{"resources", "source", "iops", "soft"}, Kind: kInt, Min: 1, Max: 10000000, Default: "600",
		Label: "Source read limit, soft (tokens/s)",
		Help:  "Snapshot read rate on the source. Lower it to be gentler on the source. Takes effect after a restart; for an immediate change use Throttle (Graph tab)."},
	{Key: "iops_hard", Path: []string{"resources", "source", "iops", "hard"}, Kind: kInt, Min: 1, Max: 10000000, Default: "none",
		Label: "Source read limit, hard (tokens/s)",
		Help:  "Ceiling the GRACE governor never exceeds. Must be at least the soft limit. Takes effect after a restart."},
	{Key: "chunk_rows", Path: []string{"bootstrap", "logical", "chunk_rows"}, Section: secInitial, Kind: kChunk, Min: 1, Max: 10000000, Default: "auto (5000)",
		Label: "Chunk rows",
		Help:  "Rows per snapshot chunk: a number, or auto. Smaller chunks mean shorter locks and less load per read."},
	{Key: "max_parallel", Path: []string{"bootstrap", "logical", "max_parallel"}, Section: secInitial, Kind: kInt, Min: 1, Max: 32, Default: "1", Both: true,
		Label: "Tables in parallel",
		Help:  "How many tables (MongoDB: collections or _id ranges of a large collection, shared by all databases of the pipeline) the snapshot copies at the same time (1-32). The source read limit is shared by all of them; memory and target connections grow with this number. Ignored for PostgreSQL sources. Takes effect after a restart."},
	{Key: "windows", Path: []string{"bootstrap", "logical", "windows"}, Section: secInitial, Kind: kWindows, Default: "any time",
		Label: "Snapshot windows",
		Help:  "Hours when the snapshot may run, local time of the process, comma-separated, for example 22:00-06:00 (may cross midnight). Empty = any time."},
	{Key: "algorithm", Path: []string{"governor", "algorithm"}, Kind: kEnum, Options: []string{"static", "onoff", "grace-v2"}, Default: "onoff",
		Label: "Governor algorithm",
		Help:  "static = fixed rate, no breaker; onoff = pause/resume by lag; grace-v2 = adaptive rate with breaker."},
	{Key: "lag_slo", Path: []string{"governor", "lag_slo"}, Kind: kDuration, Default: "5s",
		Label: "Lag target (SLO)",
		Help:  "Target replication lag, for example 5s. The governor slows or pauses the snapshot when lag exceeds it."},
	{Key: "breaker_max_ratio", Path: []string{"governor", "breaker", "strand_query_p99", "max_ratio"}, Kind: kRatio, Default: "3",
		Label: "Breaker: query latency ratio",
		Help:  "Open the breaker (pause the snapshot) when Strand's query latency exceeds this many times its baseline, for example 3. Must be greater than 1."},
	{Key: "breaker_min_latency", Path: []string{"governor", "breaker", "strand_query_p99", "min_latency"}, Kind: kDuration, Default: "20ms",
		Label: "Breaker: minimum query latency",
		Help:  "The latency ratio only counts when Strand's query p99 is at least this, for example 20ms: a jump from 1 ms to 3 ms is noise, not an overloaded source."},
	{Key: "replica_lag_max", Path: []string{"governor", "breaker", "replica_lag", "max"}, Kind: kDuration, Default: "off",
		Label: "Breaker: replica lag max",
		Help:  "Open the breaker when a source replica lags more than this, for example 30s."},
	{Key: "workers", Path: []string{"resources", "workers", "max"}, Kind: kInt, Min: 1, Max: 1024, Default: "8",
		Label: "Target workers",
		Help:  "Apply threads on the target (relaxed commit order; strict always uses 1). Takes effect after a restart."},
	{Key: "snapshot_batch", Path: []string{"mongodb", "snapshot_batch"}, Kind: kInt, Min: 1, Max: 100000, Default: "1000", Mongo: true,
		Label: "Snapshot batch (documents)",
		Help:  "Documents per snapshot write transaction on the target. Takes effect after a restart."},
	{Key: "stream_batch", Path: []string{"mongodb", "stream_batch"}, Kind: kInt, Min: 1, Max: 100000, Default: "2000", Mongo: true,
		Label: "Stream batch (change events)",
		Help:  "Change events per apply transaction on the target. Takes effect after a restart."},
	{Key: "split_min_docs", Path: []string{"mongodb", "split_min_docs"}, Kind: kInt, Min: -1, Max: 1000000000, Default: "100000", Mongo: true,
		Label: "Split large collections (documents per range)",
		Help:  "A collection with at least twice this many documents is copied by several workers (Tables in parallel), each copying a range of _id of at least this size. -1 = never split. Takes effect for collections whose copy has not started, after a restart."},
	{Key: "lease_ttl", Path: []string{"mongodb", "lease_ttl"}, Kind: kDuration, Default: "45s", Mongo: true,
		Label: "Lease TTL",
		Help:  "How long the pipeline lease survives a crashed instance before another may take over, for example 45s. Takes effect after a restart."},
}

// mongoConfig: cấu hình (đã parse) là pipeline MongoDB (source.kind mongodb).
func mongoConfig(root *yaml.Node) bool {
	if root == nil {
		return false
	}
	n := lookupPath(root, []string{"source", "kind"})
	return n != nil && isMongo(nodeText(n))
}

func tuningDefByKey(k string) *tuningDef {
	for i := range tuningDefs {
		if tuningDefs[i].Key == k {
			return &tuningDefs[i]
		}
	}
	return nil
}

var windowRE = regexp.MustCompile(`^([01]?[0-9]|2[0-3]):[0-5][0-9]-([01]?[0-9]|2[0-3]):[0-5][0-9]$`)

func validateDuration(s string) error {
	d, err := time.ParseDuration(s)
	if err != nil || d <= 0 || d > 24*time.Hour {
		return fmt.Errorf("%q is not a duration between 1ms and 24h (examples: 5s, 30s, 2m)", s)
	}
	return nil
}

func validateRatio(x float64) error {
	if math.IsNaN(x) || x <= 1 || x > 1000 {
		return fmt.Errorf("%g must be greater than 1 and at most 1000 (for example 3)", x)
	}
	return nil
}

func validateWindowList(ws []string) error {
	for _, w := range ws {
		if !windowRE.MatchString(w) {
			return fmt.Errorf("%q is not a time window; use HH:MM-HH:MM, for example 22:00-06:00", w)
		}
	}
	return nil
}

func validateAlgorithm(a string) error {
	switch a {
	case "static", "onoff", "grace-v2":
		return nil
	}
	return fmt.Errorf("%q: want static, onoff or grace-v2", a)
}

func validateIOPSPair(soft, hard int) error {
	if soft > 0 && hard > 0 && hard < soft {
		return fmt.Errorf("iops_hard (%d) must be at least iops_soft (%d)", hard, soft)
	}
	return nil
}

// parseTuningValue chuẩn hóa một giá trị nhập vào thành chuỗi hợp lệ ("" = bỏ khóa, về mặc định).
// Windows trả về chuỗi nối bằng ",".
func parseTuningValue(d *tuningDef, raw any) (string, error) {
	var s string
	switch v := raw.(type) {
	case nil:
		return "", nil
	case string:
		s = strings.TrimSpace(v)
	case json.Number:
		s = v.String()
	case float64:
		s = strconv.FormatFloat(v, 'f', -1, 64)
	case bool:
		if d.Kind != kBool {
			return "", errors.New("want a value, not true/false")
		}
		s = strconv.FormatBool(v)
	case []any:
		parts := make([]string, 0, len(v))
		for _, e := range v {
			es, ok := e.(string)
			if !ok {
				return "", errors.New("want a list of strings")
			}
			if es = strings.TrimSpace(es); es != "" {
				parts = append(parts, es)
			}
		}
		s = strings.Join(parts, ",")
	default:
		return "", errors.New("unsupported value type")
	}
	if s == "" {
		if d.Required {
			return "", errors.New("required")
		}
		return "", nil
	}
	// Strand expands ${VAR} and $VAR anywhere in the config text before reading it (there is no escape), so
	// a "$" would change the value or put an environment value, a password included, in its place.
	if strings.Contains(s, "$") {
		return "", errors.New(`"$" is not allowed: the config expands environment variables`)
	}
	switch d.Kind {
	case kText:
		if d.Pattern == hostRE && strings.Contains(s, ":") {
			if ip := net.ParseIP(s); ip == nil || ip.To4() != nil {
				return "", fmt.Errorf("%q is not %s", s, d.PatternHelp)
			}
			return s, nil
		}
		if d.Pattern != nil && !d.Pattern.MatchString(s) {
			return "", fmt.Errorf("%q is not %s", s, d.PatternHelp)
		}
		return s, nil
	case kList:
		var items []string
		for _, it := range strings.FieldsFunc(s, func(r rune) bool { return r == ',' || r == '\n' || r == ';' }) {
			if it = strings.TrimSpace(it); it == "" {
				continue
			}
			if d.Pattern != nil && !d.Pattern.MatchString(it) {
				return "", fmt.Errorf("%q is not %s", it, d.PatternHelp)
			}
			items = append(items, it)
		}
		if len(items) == 0 && d.Required {
			return "", errors.New("required")
		}
		return strings.Join(items, ","), nil
	case kBool:
		b, err := strconv.ParseBool(s)
		if err != nil {
			return "", fmt.Errorf("%q: want true or false", s)
		}
		return strconv.FormatBool(b), nil
	case kMap, kPerTable:
		pairs, err := parsePairs(d, s)
		if err != nil {
			return "", err
		}
		return joinPairs(pairs), nil
	case kTunnel:
		if !sshprofile.ValidID(s) {
			return "", fmt.Errorf("%q is not a saved SSH host", s)
		}
		return s, nil
	case kMongoDBs:
		var dbs []string
		for _, it := range strings.FieldsFunc(s, func(r rune) bool { return r == ',' || r == '\n' || r == ';' }) {
			if it = strings.TrimSpace(it); it == "" {
				continue
			}
			if !d.Pattern.MatchString(it) {
				return "", fmt.Errorf("%q is not %s", it, d.PatternHelp)
			}
			if slices.Contains(dbs, it) {
				return "", fmt.Errorf("%q is listed twice", it)
			}
			dbs = append(dbs, it)
		}
		if len(dbs) == 0 {
			return "", errors.New("required")
		}
		return strings.Join(dbs, ","), nil
	case kInt:
		n, err := strconv.Atoi(s)
		if err != nil || n < d.Min || n > d.Max {
			return "", fmt.Errorf("%q is not an integer between %d and %d", s, d.Min, d.Max)
		}
		return strconv.Itoa(n), nil
	case kChunk:
		if strings.EqualFold(s, "auto") {
			return "auto", nil
		}
		n, err := strconv.Atoi(s)
		if err != nil || n < d.Min || n > d.Max {
			return "", fmt.Errorf("%q is not auto or an integer between %d and %d", s, d.Min, d.Max)
		}
		return strconv.Itoa(n), nil
	case kWindows:
		var ws []string
		for _, w := range strings.FieldsFunc(s, func(r rune) bool { return r == ',' || r == ';' }) {
			if w = strings.TrimSpace(w); w != "" {
				ws = append(ws, w)
			}
		}
		if err := validateWindowList(ws); err != nil {
			return "", err
		}
		return strings.Join(ws, ","), nil
	case kEnum:
		if !slices.Contains(d.Options, s) {
			return "", fmt.Errorf("%q: want %s", s, strings.Join(d.Options, ", "))
		}
		return s, nil
	case kDuration:
		if d.MaxDur > 0 {
			v, err := time.ParseDuration(s)
			if err != nil || v < d.MinDur || v > d.MaxDur {
				return "", fmt.Errorf("%q is not a duration between %s and %s", s, d.MinDur, d.MaxDur)
			}
			return s, nil
		}
		if err := validateDuration(s); err != nil {
			return "", err
		}
		return s, nil
	case kRatio:
		x, err := strconv.ParseFloat(s, 64)
		if err != nil {
			return "", fmt.Errorf("%q is not a number", s)
		}
		if err := validateRatio(x); err != nil {
			return "", err
		}
		return strconv.FormatFloat(x, 'f', -1, 64), nil
	}
	return "", errors.New("unknown field kind")
}

type pair struct{ K, V string }

// parsePairs reads one "key = value" per line (kMap, kPerTable).
func parsePairs(d *tuningDef, s string) ([]pair, error) {
	var out []pair
	seen := map[string]bool{}
	for _, line := range strings.Split(s, "\n") {
		if line = strings.TrimSpace(line); line == "" {
			continue
		}
		k, v, ok := strings.Cut(line, "=")
		if !ok {
			return nil, fmt.Errorf("%q: write one entry per line as key = value", line)
		}
		k, v = strings.TrimSpace(k), strings.TrimSpace(v)
		if !d.Pattern.MatchString(k) {
			return nil, fmt.Errorf("%q is not %s", k, d.PatternHelp)
		}
		if d.Kind == kPerTable {
			v = strings.ToLower(v)
			if v != "logical" && v != "seed" {
				return nil, fmt.Errorf("%s = %q: want logical or seed", k, v)
			}
		} else if !d.ValuePattern.MatchString(v) {
			return nil, fmt.Errorf("%s = %q: the value is not %s", k, v, d.ValueHelp)
		}
		if seen[k] {
			return nil, fmt.Errorf("%q is listed twice", k)
		}
		seen[k] = true
		out = append(out, pair{k, v})
	}
	return out, nil
}

func joinPairs(ps []pair) string {
	lines := make([]string, len(ps))
	for i, p := range ps {
		lines[i] = p.K + " = " + p.V
	}
	return strings.Join(lines, "\n")
}

// settingValueText is how the form shows a setting's value from the file ("" = not set).
func settingValueText(root *yaml.Node, d *tuningDef) string {
	if root == nil {
		return ""
	}
	switch d.Kind {
	case kMongoDBs:
		if n := lookupPath(root, d.Path); n != nil && nodeText(n) != "" {
			return nodeText(n)
		}
		if n := lookupPath(root, []string{d.Path[0], "database"}); n != nil {
			return nodeText(n)
		}
		return ""
	}
	n := lookupPath(root, d.Path)
	if n == nil {
		return ""
	}
	switch d.Kind {
	case kMap, kPerTable:
		if n.Kind != yaml.MappingNode {
			return nodeText(n)
		}
		var ps []pair
		for i := 0; i+1 < len(n.Content); i += 2 {
			v := n.Content[i+1]
			if d.Kind == kPerTable {
				v = lookupPathOr(v, "mode")
			}
			ps = append(ps, pair{n.Content[i].Value, nodeText(v)})
		}
		return joinPairs(ps)
	case kTunnel:
		if n.Kind != yaml.MappingNode {
			return nodeText(n)
		}
		if id := nodeText(lookupPathOr(n, "profile")); id != "" {
			return id
		}
		addr := nodeText(lookupPathOr(n, "host"))
		if port := nodeText(lookupPathOr(n, "port")); port != "" {
			addr += ":" + port
		}
		if user := nodeText(lookupPathOr(n, "user")); user != "" {
			addr = user + "@" + addr
		}
		return "inline " + addr
	}
	return nodeText(n)
}

// setSpecial writes a kMap, kPerTable, kTunnel or kMongoDBs value ("" = remove), keeping what it can of the
// existing nodes (comments, the other keys of a per_table entry).
func setSpecial(root *yaml.Node, d *tuningDef, val string) {
	parent := lookupPath(root, d.Path[:len(d.Path)-1])
	last := d.Path[len(d.Path)-1]
	switch d.Kind {
	case kMongoDBs:
		dbs := strings.Split(val, ",")
		if len(dbs) == 1 {
			removePath(root, d.Path)
			setPath(root, &tuningDef{Path: []string{d.Path[0], "database"}, Kind: kText}, dbs[0])
			return
		}
		removePath(root, []string{d.Path[0], "database"})
		setPath(root, &tuningDef{Path: d.Path, Kind: kList}, val)
		if n := lookupPath(root, d.Path); n != nil {
			n.Style = 0
		}
		return
	case kTunnel:
		if val == "" {
			removePath(root, d.Path)
			return
		}
		node := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map", Content: []*yaml.Node{
			{Kind: yaml.ScalarNode, Tag: "!!str", Value: "profile"}, {Kind: yaml.ScalarNode, Tag: "!!str", Value: val}}}
		setNode(root, d.Path, node)
		return
	}
	if val == "" {
		removePath(root, d.Path)
		return
	}
	var old *yaml.Node
	if parent != nil {
		old = mapGet(parent, last)
	}
	pairs, _ := parsePairs(d, val)
	m := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
	for _, p := range pairs {
		var k, v *yaml.Node
		if old != nil && old.Kind == yaml.MappingNode {
			for i := 0; i+1 < len(old.Content); i += 2 {
				if old.Content[i].Value == p.K {
					k, v = old.Content[i], old.Content[i+1]
				}
			}
		}
		if k == nil {
			k = &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: p.K, Style: yaml.DoubleQuotedStyle}
		}
		switch {
		case d.Kind == kMap:
			if v == nil || v.Kind != yaml.ScalarNode || v.Value != p.V {
				v = &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: p.V, Style: yaml.DoubleQuotedStyle}
			}
		case v != nil && v.Kind == yaml.MappingNode:
			setPath(v, &tuningDef{Path: []string{"mode"}, Kind: kText}, p.V)
		default:
			v = &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map", Content: []*yaml.Node{
				{Kind: yaml.ScalarNode, Tag: "!!str", Value: "mode"}, {Kind: yaml.ScalarNode, Tag: "!!str", Value: p.V}}}
		}
		m.Content = append(m.Content, k, v)
	}
	if old != nil {
		m.HeadComment, m.LineComment, m.FootComment = old.HeadComment, old.LineComment, old.FootComment
	}
	setNode(root, d.Path, m)
}

// setNode puts node at path, creating the parent mappings.
func setNode(root *yaml.Node, path []string, node *yaml.Node) {
	m := root
	for _, k := range path[:len(path)-1] {
		next := mapGet(m, k)
		switch {
		case next == nil:
			next = &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
			m.Content = append(m.Content, &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: k}, next)
		case next.Kind != yaml.MappingNode:
			next.Kind, next.Tag, next.Value, next.Style, next.Content = yaml.MappingNode, "!!map", "", 0, nil
		}
		m = next
	}
	last := path[len(path)-1]
	for i := 0; i+1 < len(m.Content); i += 2 {
		if m.Content[i].Value == last {
			m.Content[i+1] = node
			return
		}
	}
	m.Content = append(m.Content, &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: last}, node)
}

func specialKind(k tuningKind) bool {
	return k == kMap || k == kPerTable || k == kTunnel || k == kMongoDBs
}

// ---- thao tác trên cây node YAML ----

func docMapping(doc *yaml.Node) (*yaml.Node, error) {
	if doc.Kind == yaml.DocumentNode && len(doc.Content) == 1 {
		doc = doc.Content[0]
	}
	if doc.Kind != yaml.MappingNode {
		return nil, errors.New("the config file is not a YAML mapping")
	}
	return doc, nil
}

func mapGet(m *yaml.Node, key string) *yaml.Node {
	for i := 0; i+1 < len(m.Content); i += 2 {
		if m.Content[i].Value == key {
			return m.Content[i+1]
		}
	}
	return nil
}

func lookupPath(root *yaml.Node, path []string) *yaml.Node {
	n := root
	for _, k := range path {
		if n == nil || n.Kind != yaml.MappingNode {
			return nil
		}
		n = mapGet(n, k)
	}
	return n
}

func nodeText(n *yaml.Node) string {
	switch n.Kind {
	case yaml.ScalarNode:
		if n.Tag == "!!null" {
			return ""
		}
		return n.Value
	case yaml.SequenceNode:
		parts := make([]string, 0, len(n.Content))
		for _, c := range n.Content {
			parts = append(parts, c.Value)
		}
		return strings.Join(parts, ", ")
	}
	return ""
}

func fillValueNode(n *yaml.Node, d *tuningDef, val string) {
	switch d.Kind {
	case kWindows, kList:
		n.Kind, n.Tag, n.Value, n.Style = yaml.SequenceNode, "!!seq", "", yaml.FlowStyle
		n.Content = nil
		for _, w := range strings.Split(val, ",") {
			n.Content = append(n.Content, &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: w, Style: yaml.DoubleQuotedStyle})
		}
	case kInt:
		n.Kind, n.Tag, n.Value, n.Style, n.Content = yaml.ScalarNode, "!!int", val, 0, nil
	case kChunk:
		tag := "!!int"
		if val == "auto" {
			tag = "!!str"
		}
		n.Kind, n.Tag, n.Value, n.Style, n.Content = yaml.ScalarNode, tag, val, 0, nil
	case kRatio:
		n.Kind, n.Tag, n.Value, n.Style, n.Content = yaml.ScalarNode, "!!float", val, 0, nil
	case kBool:
		n.Kind, n.Tag, n.Value, n.Style, n.Content = yaml.ScalarNode, "!!bool", val, 0, nil
	default:
		n.Kind, n.Tag, n.Value, n.Style, n.Content = yaml.ScalarNode, "!!str", val, 0, nil
		// on/off/yes/no are booleans to YAML 1.1 readers: keep them a string.
		switch strings.ToLower(val) {
		case "on", "off", "yes", "no", "y", "n", "true", "false":
			n.Style = yaml.DoubleQuotedStyle
		}
	}
}

func setPath(root *yaml.Node, d *tuningDef, val string) {
	m := root
	for _, k := range d.Path[:len(d.Path)-1] {
		next := mapGet(m, k)
		switch {
		case next == nil:
			next = &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
			m.Content = append(m.Content, &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: k}, next)
		case next.Kind != yaml.MappingNode: // khóa có sẵn nhưng null/rỗng: thành mapping, giữ comment
			next.Kind, next.Tag, next.Value, next.Style, next.Content = yaml.MappingNode, "!!map", "", 0, nil
		}
		m = next
	}
	last := d.Path[len(d.Path)-1]
	if n := mapGet(m, last); n != nil {
		fillValueNode(n, d, val)
		return
	}
	nn := &yaml.Node{}
	fillValueNode(nn, d, val)
	m.Content = append(m.Content, &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: last}, nn)
}

// removePath xóa khóa và dọn các mapping cha rỗng do việc xóa tạo ra.
func removePath(m *yaml.Node, path []string) {
	if m == nil || m.Kind != yaml.MappingNode {
		return
	}
	for i := 0; i+1 < len(m.Content); i += 2 {
		if m.Content[i].Value != path[0] {
			continue
		}
		if len(path) == 1 {
			m.Content = append(m.Content[:i], m.Content[i+2:]...)
			return
		}
		child := m.Content[i+1]
		removePath(child, path[1:])
		if child.Kind == yaml.MappingNode && len(child.Content) == 0 {
			m.Content = append(m.Content[:i], m.Content[i+2:]...)
		}
		return
	}
}

// TuningField: một khóa trong view/response.
type TuningField struct {
	Key     string   `json:"key"`
	Label   string   `json:"label"`
	Help    string   `json:"help"`
	Value   string   `json:"value"`   // giá trị hiện tại trong file ("" nếu vắng)
	Set     bool     `json:"set"`     // khóa có trong file
	Default string   `json:"default"` // mặc định của Strand (hiển thị)
	YAMLKey string   `json:"yaml_key"`
	Options []string `json:"options,omitempty"`
	// Kind: text, list, enum or bool (how the form shows it); Required: cannot be left empty.
	Kind     string `json:"kind"`
	Required bool   `json:"required,omitempty"`
	// Custom: an enum/bool whose value in the file is written differently from the options (Strict,
	// TRUE...); the form keeps it as its own selected choice so saving another field does not drop it.
	Custom bool `json:"custom,omitempty"`
	// Choices: the options of a tunnel field with their labels (saved SSH hosts).
	Choices []TuningChoice `json:"choices,omitempty"`
}

type TuningChoice struct {
	Value string `json:"value"`
	Label string `json:"label"`
}

type TuningView struct {
	Path   string        `json:"path"`
	Fields []TuningField `json:"fields"`
	Error  string        `json:"error,omitempty"`
	// Sections: the fields grouped for the Settings form, with a note per section.
	Sections []TuningSection `json:"sections,omitempty"`
	// OtherKeys: keys of the config file the form does not cover (kept as they are when saving).
	OtherKeys []string `json:"other_keys,omitempty"`
	// Revision identifies the config text the values come from (send it back as base_revision).
	Revision string `json:"revision,omitempty"`
}

// settingsRevision: a short fingerprint of the config text.
func settingsRevision(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:8])
}

type TuningSection struct {
	Name   string        `json:"name"`
	Note   string        `json:"note,omitempty"`
	Fields []TuningField `json:"fields"`
}

// managedKeys: keys Strand writes and manages itself, not shown as "other settings".
var managedKeys = map[string]bool{
	"version": true, "name": true, "source.kind": true, "target.kind": true,
	"source.password_env": true, "target.password_env": true, "source.password": true, "target.password": true,
	"source.dsn": true, "target.dsn": true, "source.dsn_env": true, "target.dsn_env": true,
	"source.uri": true, "target.uri": true, "source.uri_env": true, "target.uri_env": true,
	"source.create_slot": true, "source.publication": true,
	"observability.admin_socket": true, "observability.metrics": true, "observability.log.format": true,
	"resources.spool.path": true,
}

// leafKeys lists the dotted paths of the scalar and list values under n.
func leafKeys(n *yaml.Node, prefix string, out *[]string) {
	if n.Kind != yaml.MappingNode {
		*out = append(*out, prefix)
		return
	}
	for i := 0; i+1 < len(n.Content); i += 2 {
		k := n.Content[i].Value
		if prefix != "" {
			k = prefix + "." + k
		}
		if strings.HasSuffix(k, "ssh_tunnel") {
			continue // shown in the section note
		}
		leafKeys(n.Content[i+1], k, out)
	}
}

func sectionNote(root *yaml.Node, section string) string {
	side := map[string]string{secSource: "source", secTarget: "target"}[section]
	if side == "" || root == nil {
		return ""
	}
	var parts []string
	kind := kindOf(root, side)
	if kind != "" && !fieldConn(side)(root) {
		parts = append(parts, kind+": the connection string is kept encrypted in Pipeline credentials below.")
	}
	return strings.Join(parts, " ")
}

func lookupPathOr(n *yaml.Node, key string) *yaml.Node {
	if c := lookupPath(n, []string{key}); c != nil {
		return c
	}
	return &yaml.Node{Kind: yaml.ScalarNode}
}

// tuningView: admin = the caller may see the saved SSH hosts (the Tunnels page is admin-only); others see
// the tunnel a pipeline uses by its name only.
func (s *Server) tuningView(p *Pipeline, admin bool) TuningView {
	v := TuningView{Path: p.ConfigPath, Fields: []TuningField{}}
	s.materialize(p.Name)
	raw := s.getOriginalConfig(p)
	if len(raw) == 0 {
		var err error
		raw, err = os.ReadFile(p.ConfigPath)
		if err != nil {
			v.Error = "cannot read config file: " + err.Error()
			return v
		}
	}
	v.Revision = settingsRevision(raw)
	var doc yaml.Node
	var root *yaml.Node
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		v.Error = "config is not valid YAML: " + MaskSecrets(err.Error())
	} else if root, err = docMapping(&doc); err != nil {
		v.Error = err.Error()
		root = nil
	}
	bySection := map[string][]TuningField{}
	covered := map[string]bool{}
	var tunnels []TuningChoice
	if admin {
		for _, pv := range s.sshProfileViews(context.Background()) {
			tunnels = append(tunnels, TuningChoice{Value: pv.ID, Label: pv.ID + " (" + pv.Address + ")"})
		}
	}
	for _, d := range tuningDefs {
		covered[strings.Join(d.Path, ".")] = true
		if !d.appliesTo(root) {
			continue // khóa của loại pipeline khác
		}
		if d.Kind == kMongoDBs {
			covered[d.Path[0]+".database"] = true
		}
		f := TuningField{Key: d.Key, Label: d.Label, Help: d.Help, Default: d.Default,
			YAMLKey: strings.Join(d.Path, "."), Options: d.Options, Kind: kindName(d.Kind), Required: d.Required}
		if t := settingValueText(root, &d); t != "" {
			f.Value, f.Set = t, true
		}
		if d.Kind == kTunnel {
			f.Choices = tunnels
		}
		switch {
		case !f.Set:
		case d.Kind == kBool:
			f.Custom = f.Value != "true" && f.Value != "false"
		case d.Kind == kEnum:
			f.Custom = !slices.Contains(d.Options, f.Value)
		case d.Kind == kTunnel:
			f.Custom = !slices.ContainsFunc(tunnels, func(c TuningChoice) bool { return c.Value == f.Value })
		}
		v.Fields = append(v.Fields, f)
		bySection[d.section()] = append(bySection[d.section()], f)
	}
	for _, name := range settingSections {
		if fs := bySection[name]; len(fs) > 0 || sectionNote(root, name) != "" {
			v.Sections = append(v.Sections, TuningSection{Name: name, Note: sectionNote(root, name), Fields: fs})
		}
	}
	if root != nil {
		var leaves []string
		leafKeys(root, "", &leaves)
		for _, k := range leaves {
			if !covered[k] && !managedKeys[k] && !coveredPrefix(covered, k) {
				v.OtherKeys = append(v.OtherKeys, k)
			}
		}
	}
	return v
}

// coveredPrefix: k is inside a mapping the form edits as a whole (tables.rename.<table>...).
func coveredPrefix(covered map[string]bool, k string) bool {
	for i := strings.LastIndexByte(k, '.'); i > 0; i = strings.LastIndexByte(k[:i], '.') {
		if covered[k[:i]] {
			return true
		}
	}
	return false
}

func kindName(k tuningKind) string {
	switch k {
	case kList, kWindows, kMongoDBs:
		return "list"
	case kMap, kPerTable:
		return "lines"
	case kTunnel:
		return "tunnel"
	case kBool:
		return "bool"
	case kEnum:
		return "enum"
	}
	return "text"
}

// tuningFieldErrors: lỗi theo từng trường, trả 400.
type tuningFieldErrors map[string]string

func (e tuningFieldErrors) Error() string {
	var parts []string
	for _, d := range tuningDefs {
		if m, ok := e[d.Key]; ok {
			parts = append(parts, d.Key+": "+m)
		}
	}
	for k, m := range e {
		if tuningDefByKey(k) == nil {
			parts = append(parts, k+": "+m)
		}
	}
	return strings.Join(parts, "; ")
}

// sameSetting: the value already in the file means the same as v (Strand reads enums case-insensitively,
// and YAML booleans have several spellings), so the key is left as written.
func sameSetting(d *tuningDef, before, v string) bool {
	switch d.Kind {
	case kEnum:
		return strings.EqualFold(strings.TrimSpace(before), v)
	case kBool:
		b, err := strconv.ParseBool(strings.TrimSpace(before))
		return err == nil && strconv.FormatBool(b) == v
	}
	return false
}

// unsafeYAMLDoc: a document the form must not rewrite: more than one YAML document (only the first would
// be kept) or an alias on a path the form changes (the shared anchor would change or be lost).
func unsafeYAMLDoc(orig []byte, root *yaml.Node, paths [][]string) error {
	dec := yaml.NewDecoder(bytes.NewReader(orig))
	docs := 0
	for {
		var n yaml.Node
		if err := dec.Decode(&n); err != nil {
			break
		}
		if docs++; docs > 1 {
			return BadRequest("the config file holds several YAML documents; edit it with the CLI or the API")
		}
	}
	for _, path := range paths {
		n := root
		for _, k := range path {
			if n == nil || n.Kind != yaml.MappingNode {
				break
			}
			for i := 0; i+1 < len(n.Content); i += 2 {
				if n.Content[i].Value == "<<" {
					return BadRequest("the config file uses YAML merge keys; edit it with the CLI or the API")
				}
			}
			n = mapGet(n, k)
			if n != nil && (n.Kind == yaml.AliasNode || n.Anchor != "") {
				return BadRequest("%s uses a YAML anchor or alias; edit it with the CLI or the API", strings.Join(path, "."))
			}
		}
		// Inside the value too (a per_table entry that is an alias of another): rewriting it would change
		// every alias of the anchor or drop what the alias carried.
		if n := lookupPath(root, path); n != nil && sharesNodes(n) {
			return BadRequest("%s uses a YAML anchor or alias; edit it with the CLI or the API", strings.Join(path, "."))
		}
	}
	return nil
}

func sharesNodes(n *yaml.Node) bool {
	if n.Kind == yaml.AliasNode || n.Anchor != "" || (n.Kind == yaml.ScalarNode && n.Value == "<<" && n.Tag == "!!merge") {
		return true
	}
	for _, c := range n.Content {
		if sharesNodes(c) {
			return true
		}
	}
	return false
}

// applyTuning áp các thay đổi (khóa vắng trong req = giữ nguyên; giá trị rỗng = xóa khóa) lên YAML gốc.
// Trả YAML mới và danh sách khóa đã đổi.
func applyTuning(orig []byte, req map[string]any) ([]byte, []string, error) {
	errs := tuningFieldErrors{}
	vals := map[string]string{}
	for k, raw := range req {
		d := tuningDefByKey(k)
		if d == nil {
			errs[k] = "unknown field"
			continue
		}
		v, err := parseTuningValue(d, raw)
		if err != nil {
			errs[k] = err.Error()
			continue
		}
		vals[k] = v
	}
	var doc yaml.Node
	if err := yaml.Unmarshal(orig, &doc); err != nil {
		return nil, nil, BadRequest("the config file is not valid YAML: %s", MaskSecrets(err.Error()))
	}
	root, err := docMapping(&doc)
	if err != nil {
		return nil, nil, BadRequest("%s", err.Error())
	}
	var paths [][]string
	for k := range vals {
		d := tuningDefByKey(k)
		paths = append(paths, d.Path)
		if d.Kind == kMongoDBs {
			paths = append(paths, []string{d.Path[0], "database"})
		}
	}
	if err := unsafeYAMLDoc(orig, root, paths); err != nil {
		return nil, nil, err
	}
	// Kiểm tra chéo hard >= soft trên giá trị hiệu lực sau khi áp.
	eff := func(k string) int {
		if v, ok := vals[k]; ok {
			n, _ := strconv.Atoi(v)
			return n
		}
		if n := lookupPath(root, tuningDefByKey(k).Path); n != nil {
			x, _ := strconv.Atoi(n.Value)
			return x
		}
		return 0
	}
	_, hasSoft := vals["iops_soft"]
	_, hasHard := vals["iops_hard"]
	if (hasSoft || hasHard) && errs["iops_soft"] == "" && errs["iops_hard"] == "" {
		if err := validateIOPSPair(eff("iops_soft"), eff("iops_hard")); err != nil {
			errs["iops_hard"] = err.Error()
		}
	}
	for k := range vals {
		if d := tuningDefByKey(k); d != nil && !d.appliesTo(root) {
			errs[k] = "not a setting of this pipeline kind or connection"
		}
	}
	if len(errs) > 0 {
		return nil, nil, errs
	}
	var changed []string
	for i := range tuningDefs {
		d := &tuningDefs[i]
		v, ok := vals[d.Key]
		if !ok {
			continue
		}
		before := settingValueText(root, d)
		if d.Kind == kWindows || d.Kind == kList || d.Kind == kMongoDBs {
			before = strings.ReplaceAll(before, ", ", ",")
		}
		if sameSetting(d, before, v) {
			continue
		}
		if specialKind(d.Kind) {
			if before != v {
				setSpecial(root, d, v)
				changed = append(changed, d.Key)
			}
			continue
		}
		if v == "" {
			if lookupPath(root, d.Path) != nil {
				removePath(root, d.Path)
				changed = append(changed, d.Key)
			}
			continue
		}
		if before == v {
			continue
		}
		setPath(root, d, v)
		changed = append(changed, d.Key)
	}
	if len(changed) == 0 {
		return orig, nil, nil
	}
	var buf bytes.Buffer
	enc := yaml.NewEncoder(&buf)
	enc.SetIndent(2)
	if err := enc.Encode(&doc); err != nil {
		return nil, nil, fmt.Errorf("encode yaml: %w", err)
	}
	_ = enc.Close()
	return buf.Bytes(), changed, nil
}

// ---- HTTP ----

type tuningResult struct {
	OK        bool     `json:"ok"`
	DryRun    bool     `json:"dry_run,omitempty"`
	Changed   []string `json:"changed"`
	Diff      string   `json:"diff"`
	Valid     *bool    `json:"valid,omitempty"`
	Output    string   `json:"output,omitempty"`
	Backup    string   `json:"backup,omitempty"`
	Restarted bool     `json:"restarted"`
	Message   string   `json:"message"`
	// Changes: what the form changed, as the operator sees it (the Web shows this, not the YAML diff).
	Changes []settingChange `json:"changes"`
}

type settingChange struct {
	Key     string `json:"key"`
	Section string `json:"section"`
	Label   string `json:"label"`
	Before  string `json:"before"` // "" = default
	After   string `json:"after"`  // "" = default
}

func settingChanges(orig, out []byte, keys []string) []settingChange {
	var a, b yaml.Node
	_ = yaml.Unmarshal(orig, &a)
	_ = yaml.Unmarshal(out, &b)
	ra, _ := docMapping(&a)
	rb, _ := docMapping(&b)
	get := settingValueText
	res := []settingChange{}
	for _, k := range keys {
		d := tuningDefByKey(k)
		if d == nil {
			continue
		}
		res = append(res, settingChange{Key: k, Section: d.section(), Label: d.Label, Before: get(ra, d), After: get(rb, d)})
	}
	return res
}

func (s *Server) apiTuningGet(w http.ResponseWriter, r *http.Request, sess *Session) {
	p := s.reg.Get(r.PathValue("name"))
	if p == nil {
		writeErr(w, http.StatusNotFound, "unknown pipeline")
		return
	}
	writeJSON(w, http.StatusOK, s.tuningView(p, sess != nil && RoleAllows(sess.Role, PermAdmin)))
}

func (s *Server) apiTuningSave(w http.ResponseWriter, r *http.Request, sess *Session) {
	p := s.reg.Get(r.PathValue("name"))
	if p == nil {
		writeErr(w, http.StatusNotFound, "unknown pipeline")
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
	dec := json.NewDecoder(r.Body)
	dec.UseNumber()
	var req map[string]any
	if err := dec.Decode(&req); err != nil || req == nil {
		writeErr(w, http.StatusBadRequest, "invalid request body")
		return
	}
	restart, _ := req["restart"].(bool)
	dry, _ := req["dry_run"].(bool)
	force, _ := req["force"].(bool)
	delete(req, "restart")
	delete(req, "dry_run")
	delete(req, "force")

	res, err := s.saveTuning(r.Context(), p, req, restart, dry, force, s.clientIP(r))
	if err != nil {
		var fe tuningFieldErrors
		var ae *ActionError
		switch {
		case errors.As(err, &fe):
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid tuning values: " + fe.Error(), "fields": fe})
		case errors.As(err, &ae):
			writeErr(w, ae.Status, ae.Msg)
		default:
			writeErr(w, http.StatusInternalServerError, err.Error())
		}
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) saveTuning(ctx context.Context, p *Pipeline, req map[string]any, restart, dry, force bool, ip string) (*tuningResult, error) {
	s.configEditMu.Lock()
	defer s.configEditMu.Unlock()
	if p == nil || p.ConfigPath == "" {
		return nil, errors.New("pipeline has no config path")
	}
	s.materialize(p.Name)
	orig := s.getOriginalConfig(p)
	if len(orig) == 0 {
		var err error
		orig, err = os.ReadFile(p.ConfigPath)
		if err != nil {
			return nil, fmt.Errorf("read config: %w", err)
		}
	}
	// The form sends the revision it was rendered from: a config changed since (another admin, the CLI, the
	// API) must not be overwritten with the values that page still shows.
	if base, _ := req["base_revision"].(string); base != "" && base != settingsRevision(orig) {
		return nil, Conflict("the configuration changed since this page was loaded: reload the page and make your change again")
	}
	delete(req, "base_revision")
	// A tunnel must name an SSH host saved on the Tunnels page (its credentials are kept there).
	for _, k := range []string{"source_ssh_tunnel", "target_ssh_tunnel"} {
		if id, ok := req[k].(string); ok && strings.TrimSpace(id) != "" && sshprofile.ValidID(strings.TrimSpace(id)) {
			if _, err := s.savedTunnel(ctx, strings.TrimSpace(id)); err != nil {
				return nil, tuningFieldErrors{k: "no saved SSH host with this name (Tunnels page)"}
			}
		}
	}
	out, changed, err := applyTuning(orig, req)
	if err != nil {
		return nil, err
	}
	res := &tuningResult{OK: true, DryRun: dry, Changed: changed, Changes: settingChanges(orig, out, changed)}
	if res.Changed == nil {
		res.Changed = []string{}
	}
	if len(changed) == 0 {
		res.Message = "No changes: the values already match the config file"
		return res, nil
	}
	oldMasked, err := MaskConfigText(orig)
	if err != nil {
		return nil, err
	}
	newMasked, err := MaskConfigText(out)
	if err != nil {
		return nil, err
	}
	res.Diff = unifiedDiff(p.ConfigPath, p.ConfigPath+" (new)", oldMasked, newMasked)
	if dry {
		vr, err := s.validateConfigContent(ctx, p, string(out))
		if err != nil {
			return nil, err
		}
		res.Valid, res.Output = &vr.Valid, vr.Output
		res.OK = vr.Valid
		res.Message = "Preview only, nothing was written"
		return res, nil
	}
	sr, err := s.saveConfigContentLocked(ctx, p, string(out), restart, force, ip)
	if err != nil {
		return nil, err
	}
	res.Backup, res.Restarted = sr.Backup, sr.Restarted
	res.Message = "Tuning saved. Read limits and most keys apply after a restart."
	if sr.Restarted {
		res.Message = "Tuning saved and the pipeline was restarted."
	}
	zero := 0
	_ = s.audit.Log(AuditEntry{IP: ip, Action: "config.tuning", Pipeline: p.Name, Result: "ok", ExitCode: &zero,
		Detail: map[string]any{"changed": changed, "backup": sr.Backup, "restarted": sr.Restarted}})
	return res, nil
}
