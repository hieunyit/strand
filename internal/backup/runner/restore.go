package runner

import (
	"archive/tar"
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver/connstring"

	"strand/internal/backup"
)

// validRestoreObjectNameRE allows single spaces inside a name ("order items"): such tables exist, are
// listed among a backup's objects, and the partial-restore filters match them exactly.
var validRestoreObjectNameRE = regexp.MustCompile(`^[A-Za-z0-9_$.-]+(?: [A-Za-z0-9_$.-]+)*$`)

// ValidateRestoreObjects checks that restore object names are valid and count does not exceed 1000.
func ValidateRestoreObjects(objects []string) error {
	if len(objects) > 1000 {
		return errors.New("too many objects: maximum is 1000")
	}
	for _, o := range objects {
		o = strings.TrimSpace(o)
		if o == "" || !validRestoreObjectNameRE.MatchString(o) {
			return fmt.Errorf("invalid object name %q: must match [A-Za-z0-9_$.-] (single spaces allowed inside)", o)
		}
	}
	return nil
}

// ValidateRestoreThreads checks that threads is in range 0..16.
func ValidateRestoreThreads(threads int) error {
	if threads < 0 || threads > 16 {
		return errors.New("threads must be between 1 and 16 (0 = default)")
	}
	return nil
}

// RestoreTarget is where a restore goes. It is always NEW: logical restores create Database (which must
// not exist) on the target server; physical restores fill Dir (which must not exist or be empty). The
// source database is never written.
type RestoreTarget struct {
	Conn       backup.ConnSpec
	Database   string
	Dir        string
	Deployment bool
	Threads    int
	Objects    []string
}

// Restore executes plan into target.
func (e *Env) Restore(ctx context.Context, plan RestorePlan, t RestoreTarget) (err error) {
	if len(plan.Chain) == 0 {
		return errors.New("restore plan has no base backup")
	}
	base := plan.Base()
	if err := RequireStandaloneBackup(base); err != nil {
		return err
	}
	if len(plan.Chain) != 1 {
		return errors.New("incremental restore requires `strand backup fetch` and the native restore tool")
	}
	if base.Method == backup.MethodMySQLDump && plan.Target != nil {
		if err := checkMySQLTargetTime(*plan.Target); err != nil {
			return err
		}
		if err := checkMySQLPITRBaseTime(base, *plan.Target); err != nil {
			return err
		}
	}
	defer func() {
		detail := map[string]any{"backup_id": base.ID, "source": base.Source, "logs": len(plan.Logs), "target_host": t.Conn.Host,
			"target_database": t.Database, "target_dir": t.Dir}
		if t.Conn.Origin != "" {
			detail["target_host"] = t.Conn.Origin
		}
		if plan.Target != nil {
			detail["target_time"] = plan.Target.UTC().Format(time.RFC3339)
		}
		if t.Threads > 0 {
			detail["threads"] = t.Threads
		}
		if len(t.Objects) > 0 {
			detail["object_count"] = len(t.Objects)
			if len(t.Objects) <= 20 {
				detail["objects"] = t.Objects
			}
		}
		err = e.audit(context.WithoutCancel(ctx), "backup.restore", err, detail)
	}()

	if t.Deployment && base.Method != backup.MethodMongodump {
		return errors.New("a deployment target is only valid for MongoDB backups")
	}
	if err := checkRuntimeTLS(base.Engine, t.Conn); err != nil {
		return err
	}

	if err := ValidateRestoreThreads(t.Threads); err != nil {
		return err
	}
	if err := ValidateRestoreObjects(t.Objects); err != nil {
		return err
	}

	if t.Dir != "" || base.Method == backup.MethodPGBaseBackup {
		if t.Threads > 0 {
			return errors.New("parallel restore is not supported for physical backups")
		}
		if len(t.Objects) > 0 {
			return errors.New("partial restore is not supported for physical backups")
		}
	}

	if t.Dir == "" && e.TryLock != nil {
		key, label, err := e.restoreTargetLock(ctx, base, t)
		if err != nil {
			return err
		}
		var inner error
		ran, err := e.TryLock(ctx, key, func(ctx context.Context) error {
			inner = e.restoreInto(ctx, plan, t)
			return nil
		})
		if err != nil {
			return errors.Join(inner, err)
		}
		if !ran {
			return fmt.Errorf("another restore into %s is running; restores into one server run one at a time (wait for it, or restore into another server)", label)
		}
		return inner
	}
	return e.restoreInto(ctx, plan, t)
}

// restoreTargetLock: khóa độc quyền theo server đích. Hai restore chồng nhau vào cùng server có thể cùng
// qua preflight "đích chưa tồn tại / deployment rỗng", rồi bước dọn khi lỗi của lệnh này xóa dữ liệu lệnh kia
// vừa ghi (review DBA). Khóa theo định danh của chính server (MySQL server_uuid; MariaDB hostname, port,
// datadir; PostgreSQL system_identifier và port), không theo địa chỉ: hai SSH tunnel tới cùng DB có hai cổng
// cục bộ khác nhau, và một server có thể được gọi bằng IP hay tên DNS (review enterprise). Không đọc được
// định danh thì khóa theo địa chỉ đã cấu hình (Conn.Origin khi đi qua tunnel). label (cho thông báo) không
// chứa thông tin đăng nhập.
func (e *Env) restoreTargetLock(ctx context.Context, base backup.Record, t RestoreTarget) (key, label string, err error) {
	if base.Method == backup.MethodMongodump {
		uri, err := MongoURI(e.Getenv, t.Conn)
		if err != nil {
			return "", "", err
		}
		cs, err := connstring.Parse(uri)
		if err != nil || len(cs.Hosts) == 0 {
			return "", "", errors.New("invalid MongoDB target connection")
		}
		var hosts []string
		for _, h := range cs.Hosts {
			hosts = append(hosts, strings.ToLower(h))
		}
		sort.Strings(hosts)
		label = strings.Join(hosts, ",")
		return "backup-restore-target:" + base.Engine + ":" + label, label, nil
	}
	label = t.Conn.Origin
	if label == "" {
		label = net.JoinHostPort(t.Conn.Host, strconv.Itoa(t.Conn.Port))
	}
	label = strings.ToLower(label)
	id, idErr := e.serverIdentity(ctx, base, t.Conn)
	if idErr != nil {
		e.logf("restore: cannot read the identity of the target server (%v); locking by its address %s", idErr, label)
		return "backup-restore-target:" + base.Engine + ":" + label, label, nil
	}
	return "backup-restore-target:" + base.Engine + ":id:" + id, label, nil
}

// serverIdentity đọc định danh ổn định của server đích (xem restoreTargetLock).
func (e *Env) serverIdentity(ctx context.Context, base backup.Record, c backup.ConnSpec) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	switch base.Engine {
	case backup.EngineMySQL:
		db, err := openBackupMySQL(e.Getenv, c)
		if err != nil {
			return "", err
		}
		defer db.Close()
		var uuid sql.NullString
		if err := db.QueryRowContext(ctx, "SELECT @@server_uuid").Scan(&uuid); err == nil && uuid.String != "" {
			return "uuid:" + strings.ToLower(uuid.String), nil
		}
		// MariaDB không có server_uuid.
		var host, dataDir string
		var port int
		if err := db.QueryRowContext(ctx, "SELECT @@hostname, @@port, @@datadir").Scan(&host, &port, &dataDir); err != nil {
			return "", err
		}
		return fmt.Sprintf("host:%s:%d:%s", strings.ToLower(host), port, dataDir), nil
	case backup.EnginePostgres:
		conn, err := connectBackupPGX(ctx, e.Getenv, c, "postgres")
		if err != nil {
			return "", err
		}
		defer conn.Close(context.WithoutCancel(ctx))
		var sysID, port string
		if err := conn.QueryRow(ctx, "SELECT system_identifier::text, current_setting('port') FROM pg_control_system()").Scan(&sysID, &port); err != nil {
			return "", err
		}
		return "sysid:" + sysID + ":" + port, nil
	}
	return "", fmt.Errorf("no server identity for engine %q", base.Engine)
}

func (e *Env) restoreInto(ctx context.Context, plan RestorePlan, t RestoreTarget) error {
	base := plan.Base()
	e.logf("restore: base %s (%s, %s) + %d log segment(s)", base.ID, base.Method, ConsistentTime(base).Format(time.RFC3339), len(plan.Logs))
	switch base.Method {
	case backup.MethodMySQLDump, backup.MethodMariaDBDump:
		return e.restoreMySQL(ctx, plan, t)
	case backup.MethodPGDump:
		return e.restorePGDump(ctx, base, t)
	case backup.MethodPGBaseBackup:
		return e.restorePGBase(ctx, plan, t)
	case backup.MethodMongodump:
		return e.restoreMongo(ctx, plan, t)
	}
	return fmt.Errorf("restore of method %q is not supported; use `strand backup fetch` and the native tool", base.Method)
}

func (e *Env) openRecord(ctx context.Context, r backup.Record) (io.ReadCloser, error) {
	repo, err := e.OpenRecordRepository(ctx, r)
	if err != nil {
		return nil, err
	}
	return repo.OpenPayload(ctx, r, e.Keys)
}

// runTool runs a native tool with stdin and waits; output goes to the log.
func (e *Env) runTool(ctx context.Context, inv Invocation, stdin io.Reader) error {
	p, err := Start(ctx, e.Getenv, inv, stdin, e.Log)
	if err != nil {
		return err
	}
	defer p.Close()
	if e.Log != nil {
		_, _ = io.Copy(e.Log, p)
	} else {
		_, _ = io.Copy(io.Discard, p)
	}
	return p.Wait()
}

func (e *Env) tmpDir() (string, error) {
	return os.MkdirTemp(e.Getenv("STRAND_BACKUP_TMPDIR"), "strand-restore-*")
}

// stageLogs decodes log segments into files of dir, returning their paths in order.
func (e *Env) stageLogs(ctx context.Context, logs []backup.Record, dir string, name func(backup.Record) string) ([]string, error) {
	var out []string
	for _, l := range logs {
		filename := name(l)
		if filename == "" || filename == "." || filename == ".." || filepath.IsAbs(filename) || filepath.Base(filename) != filename {
			return nil, fmt.Errorf("invalid staging filename for log %s", l.ID)
		}
		body, err := e.openRecord(ctx, l)
		if err != nil {
			return nil, err
		}
		p := filepath.Join(dir, filename)
		f, err := os.OpenFile(p, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
		if err == nil {
			_, err = io.Copy(f, body)
			if cerr := f.Close(); err == nil {
				err = cerr
			}
		}
		body.Close()
		if err != nil {
			return nil, fmt.Errorf("stage log %s: %w", l.ID, err)
		}
		out = append(out, p)
	}
	return out, nil
}

func (e *Env) restoreMySQL(ctx context.Context, plan RestorePlan, t RestoreTarget) (err error) {
	base := plan.Base()
	if t.Threads > 1 {
		return errors.New("parallel restore is not available for mysqldump backups")
	}
	if len(t.Objects) > 0 && (plan.Target != nil || len(plan.Logs) > 0) {
		return errors.New("partial restore with point-in-time recovery is not supported for MySQL backups")
	}
	dbs := strings.Split(base.Details["databases"], ",")
	if t.Database == "" || len(dbs) != 1 || dbs[0] == "" {
		return errors.New("a logical MySQL restore needs --target-database and a single-database dump")
	}
	if base.Details["objects"] != "" && len(t.Objects) > 0 {
		knownTables := strings.Split(base.Details["objects"], ",")
		knownMap := make(map[string]bool, len(knownTables))
		for _, k := range knownTables {
			knownMap[strings.TrimSpace(k)] = true
		}
		for _, obj := range t.Objects {
			name := strings.TrimPrefix(strings.TrimSpace(obj), dbs[0]+".")
			if !knownMap[name] {
				return fmt.Errorf("table %q not found in backup", obj)
			}
		}
	}
	client := mysqlClient(e.Getenv, t)
	if t.Conn.TLSMode != "" {
		baseTool, err := ResolveTool(e.Getenv, client.Tool)
		if err != nil {
			return err
		}
		versionCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		version := exec.CommandContext(versionCtx, baseTool, "--version")
		version.Env = baseEnv()
		output, err := version.Output()
		cancel()
		if err != nil {
			return fmt.Errorf("detect native MySQL client TLS options: %w", err)
		}
		if err := addNativeMySQLTLS(&client, t.Conn, ParseDumpVersion(string(output))); err != nil {
			return err
		}
	}
	src := dbs[0]
	db, err := openBackupMySQL(e.Getenv, t.Conn)
	if err != nil {
		return err
	}
	defer db.Close()
	var exists int
	if err := db.QueryRowContext(ctx, "SELECT count(*) FROM information_schema.SCHEMATA WHERE SCHEMA_NAME = ?", t.Database).Scan(&exists); err != nil {
		return fmt.Errorf("connect to the restore target: %v", redactAll(err.Error(), []string{password(e.Getenv, t.Conn)}))
	}
	if exists != 0 {
		return fmt.Errorf("target database %s already exists; restores never overwrite", t.Database)
	}
	// Point-in-time recovery: stage the binlogs and prove the replay stays inside the target database
	// before anything is created (see binlogGuard).
	var binlogFiles, binlogNames, binlogArgs []string
	var prescan *binlogGuard
	var forbidden map[string]bool
	if len(plan.Logs) > 0 {
		dir, err := e.tmpDir()
		if err != nil {
			return err
		}
		defer os.RemoveAll(dir)
		binlogFiles, err = e.stageLogs(ctx, plan.Logs, dir, func(l backup.Record) string { return l.Details["seq"] + "-" + l.Details["server_file"] })
		if err != nil {
			return err
		}
		for _, l := range plan.Logs {
			binlogNames = append(binlogNames, l.Details["server_file"])
		}
		targetDBs, err := mysqlDatabaseNames(ctx, db)
		if err != nil {
			return fmt.Errorf("list the databases of the restore target: %w", err)
		}
		forbidden = binlogForbiddenDatabases(src, t.Database, targetDBs)
		// Transactions already in the dump are excluded by GTID; GTIDs are stripped so the replay is not
		// skipped on a server that executed them (e.g. a new database next to the source).
		binlogArgs = []string{"--exclude-gtids=" + base.Position.GTIDSet, "--skip-gtids"}
		if plan.Target != nil {
			binlogArgs = append(binlogArgs, "--stop-datetime="+plan.Target.UTC().Format("2006-01-02 15:04:05"))
		}
		scan, err := Start(ctx, e.Getenv, Invocation{Tool: "mysqlbinlog", Args: append(slices.Clone(binlogArgs), binlogFiles...)}, nil, e.Log)
		if err != nil {
			return err
		}
		prescan = newBinlogGuard(scan, src, t.Database, forbidden, binlogNames, false)
		_, err = io.Copy(io.Discard, prescan)
		scan.Close()
		if prescan.Err() != nil {
			return prescan.Err()
		}
		if err != nil {
			return fmt.Errorf("read binlogs: %w", err)
		}
	}
	if _, err := db.ExecContext(ctx, "CREATE DATABASE `"+strings.ReplaceAll(t.Database, "`", "``")+"`"); err != nil {
		return err
	}
	createdDB := true
	defer func() {
		if err != nil && createdDB {
			cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
			defer cancel()
			if _, derr := db.ExecContext(cctx, "DROP DATABASE IF EXISTS `"+strings.ReplaceAll(t.Database, "`", "``")+"`"); derr != nil {
				err = errors.Join(err, fmt.Errorf("cleanup failed: database %s created by this restore is left on the target: %w", t.Database, derr))
			}
		}
	}()

	body, err := e.openRecord(ctx, base)
	if err != nil {
		return err
	}
	defer body.Close()

	var stream io.Reader
	var partialFilter *mysqlPartialFilter
	if len(t.Objects) > 0 {
		partialFilter = NewMySQLPartialFilterIn(body, src, t.Objects)
		stream = NewGTIDPurgedFilter(partialFilter)
	} else {
		stream = NewGTIDPurgedFilter(body)
	}

	err = e.runTool(ctx, client, stream)
	if err != nil {
		return fmt.Errorf("load dump: %w", err)
	}
	if partialFilter != nil && partialFilter.Err() != nil {
		return partialFilter.Err()
	}

	if len(plan.Logs) == 0 {
		createdDB = false
		e.logf("restore: dump of %s loaded into %s", src, t.Database)
		return nil
	}
	args := append(slices.Clone(binlogArgs), "--database="+t.Database, "--rewrite-db="+src+"->"+t.Database)
	args = append(args, binlogFiles...)
	binlog, err := Start(ctx, e.Getenv, Invocation{Tool: "mysqlbinlog", Args: args}, nil, e.Log)
	if err != nil {
		return err
	}
	defer binlog.Close()
	guard := newBinlogGuard(binlog, src, t.Database, forbidden, binlogNames, true)
	err = e.runTool(ctx, client, guard)
	if guard.Err() != nil {
		return guard.Err()
	}
	if err != nil {
		return fmt.Errorf("replay binlogs: %w", err)
	}
	if err := binlog.Wait(); err != nil {
		return err
	}
	if missed := prescan.unreplayed(guard); len(missed) > 0 {
		return fmt.Errorf("binlog statements that change %s were not replayed (at %s); the restore would silently diverge "+
			"from the source. Restore without a target time, or replay the binlogs manually", quoteMy(src), strings.Join(missed, ", "))
	}
	createdDB = false
	e.logf("restore: %s restored into %s up to %v", src, t.Database, plan.Target)
	return nil
}

func mysqlDatabaseNames(ctx context.Context, db *sql.DB) ([]string, error) {
	rows, err := db.QueryContext(ctx, "SELECT SCHEMA_NAME FROM information_schema.SCHEMATA")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, err
		}
		out = append(out, name)
	}
	return out, rows.Err()
}

func mysqlClient(getenv Getenv, t RestoreTarget) Invocation {
	inv := Invocation{Tool: "mysql", Args: append(mysqlConnArgs(t.Conn), "--binary-mode", "--default-character-set=utf8mb4", "--database="+t.Database)}
	if pw := password(getenv, t.Conn); pw != "" {
		inv.Env = append(inv.Env, "MYSQL_PWD="+pw)
	}
	return inv
}

func (e *Env) restorePGDump(ctx context.Context, base backup.Record, t RestoreTarget) (err error) {
	if t.Database == "" {
		return errors.New("a pg_dump restore needs --target-database")
	}

	var archiveFile string
	var listFile string
	dir, err := e.tmpDir()
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	_ = os.Chmod(dir, 0o700)

	needStage := t.Threads > 1 || len(t.Objects) > 0
	if needStage {
		archiveFile = filepath.Join(dir, "archive.dump")
		f, err := os.OpenFile(archiveFile, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
		if err != nil {
			return fmt.Errorf("stage pg_dump archive: %w", err)
		}
		body, err := e.openRecord(ctx, base)
		if err != nil {
			f.Close()
			return err
		}
		_, copyErr := io.Copy(f, body)
		closeErr := f.Close()
		body.Close()
		if copyErr != nil {
			if errors.Is(copyErr, syscall.ENOSPC) || strings.Contains(strings.ToLower(copyErr.Error()), "no space") {
				return fmt.Errorf("stage pg_dump archive: disk full: %w", copyErr)
			}
			return fmt.Errorf("stage pg_dump archive: %w", copyErr)
		}
		if closeErr != nil {
			return fmt.Errorf("stage pg_dump archive: %w", closeErr)
		}

		if len(t.Objects) > 0 {
			// Extract TOC before creating anything
			var tocBuf bytes.Buffer
			tocProc, err := Start(ctx, e.Getenv, Invocation{Tool: "pg_restore", Args: []string{"-l", archiveFile}}, nil, nil)
			if err != nil {
				return fmt.Errorf("read pg_dump TOC: %w", err)
			}
			_, _ = io.Copy(&tocBuf, tocProc)
			tocProc.Close()
			if err := tocProc.Wait(); err != nil {
				return fmt.Errorf("read pg_dump TOC: %w", err)
			}

			// Extract schema metadata (sequence ownership, indexes, FK constraints)
			var schemaBuf bytes.Buffer
			schemaProc, err := Start(ctx, e.Getenv, Invocation{Tool: "pg_restore", Args: []string{"-s", "-f", "-", archiveFile}}, nil, nil)
			if err != nil {
				return fmt.Errorf("read pg_dump schema metadata: %w", err)
			}
			_, _ = io.Copy(&schemaBuf, schemaProc)
			schemaProc.Close()
			if err := schemaProc.Wait(); err != nil {
				return fmt.Errorf("read pg_dump schema metadata: %w", err)
			}
			info, err := parsePGSchemaMetadata(schemaBuf.Bytes())
			if err != nil {
				return fmt.Errorf("parse pg_dump schema metadata: %w", err)
			}

			filteredTOC, warnings, err := FilterPGTOC(tocBuf.Bytes(), t.Objects, info)
			if err != nil {
				return err
			}
			for _, w := range warnings {
				e.logf("warning: %s", w)
			}
			listFile = filepath.Join(dir, "filtered.list")
			if err := os.WriteFile(listFile, filteredTOC, 0o600); err != nil {
				return fmt.Errorf("write filtered TOC list: %w", err)
			}
		}
	}

	admin, err := connectBackupPG(ctx, e.Getenv, t.Conn, "postgres", false)
	if err != nil {
		return fmt.Errorf("connect to the restore target: %v", redactAll(err.Error(), []string{password(e.Getenv, t.Conn)}))
	}
	defer admin.Close(context.Background())
	res, err := admin.Exec(ctx, "SELECT 1 FROM pg_database WHERE datname = '"+strings.ReplaceAll(t.Database, "'", "''")+"'").ReadAll()
	if err != nil {
		return err
	}
	if len(res) > 0 && len(res[0].Rows) > 0 {
		return fmt.Errorf("target database %s already exists; restores never overwrite", t.Database)
	}
	if _, err := admin.Exec(ctx, `CREATE DATABASE "`+strings.ReplaceAll(t.Database, `"`, `""`)+`"`).ReadAll(); err != nil {
		return err
	}
	createdDB := true
	defer func() {
		if err != nil && createdDB {
			cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
			defer cancel()
			conn := admin
			if conn.IsClosed() {
				c, cerr := connectBackupPG(cctx, e.Getenv, t.Conn, "postgres", false)
				if cerr != nil {
					err = errors.Join(err, fmt.Errorf("cleanup failed: database %s created by this restore is left on the target: %v",
						t.Database, redactAll(cerr.Error(), []string{password(e.Getenv, t.Conn)})))
					return
				}
				defer c.Close(context.Background())
				conn = c
			}
			if derr := dropPGDatabase(cctx, conn, t.Database); derr != nil {
				err = errors.Join(err, fmt.Errorf("cleanup failed: database %s created by this restore is left on the target: %w", t.Database, derr))
			}
		}
	}()

	args := []string{"--host=" + t.Conn.Host, "--dbname=" + t.Database, "--no-owner", "--no-privileges", "--exit-on-error", "--no-password"}
	if t.Conn.Port > 0 {
		args = append(args, "--port="+strconv.Itoa(t.Conn.Port))
	}
	if t.Conn.User != "" {
		args = append(args, "--username="+t.Conn.User)
	}
	if t.Threads > 1 {
		args = append(args, fmt.Sprintf("-j%d", t.Threads))
	}
	if listFile != "" {
		args = append(args, "-L", listFile)
	}

	var stdin io.Reader
	var header []byte
	if needStage {
		args = append(args, archiveFile)
		if f, err := os.Open(archiveFile); err == nil {
			header = make([]byte, 8)
			n, _ := io.ReadFull(f, header)
			header = header[:n]
			f.Close()
		}
	} else {
		body, err := e.openRecord(ctx, base)
		if err != nil {
			return err
		}
		defer body.Close()
		br := bufio.NewReader(body)
		header, _ = br.Peek(8)
		stdin = br
	}

	tool, err := SelectPGRestore(ctx, e.Getenv, admin.ParameterStatus("server_version"), header)
	if err != nil {
		return err
	}
	if tool != "pg_restore" {
		e.logf("restore: PostgreSQL %s target, using %s", admin.ParameterStatus("server_version"), tool)
	}
	inv := Invocation{Tool: tool, Args: args}
	if pw := password(e.Getenv, t.Conn); pw != "" {
		inv.Env = []string{"PGPASSWORD=" + pw}
	}
	if err := addNativePGTLS(&inv, t.Conn); err != nil {
		return err
	}
	if err := e.runTool(ctx, inv, stdin); err != nil {
		return err
	}
	createdDB = false
	return nil
}

// dropPGDatabase drops a database a restore created. DROP DATABASE ... WITH (FORCE) exists from PostgreSQL
// 13; on older servers new connections are refused and the other sessions on the database are terminated
// before the DROP. Errors are returned, never discarded.
func dropPGDatabase(ctx context.Context, c *pgconn.PgConn, name string) error {
	ident := `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
	literal := "'" + strings.ReplaceAll(name, "'", "''") + "'"
	res, err := c.Exec(ctx, "SELECT current_setting('server_version_num')").ReadAll()
	if err != nil {
		return fmt.Errorf("read server_version_num: %w", err)
	}
	if len(res) == 0 || len(res[0].Rows) == 0 || len(res[0].Rows[0]) == 0 {
		return errors.New("read server_version_num: no result")
	}
	version, err := strconv.Atoi(string(res[0].Rows[0][0]))
	if err != nil {
		return fmt.Errorf("parse server_version_num %q: %w", res[0].Rows[0][0], err)
	}
	if version >= 130000 {
		if _, err := c.Exec(ctx, "DROP DATABASE IF EXISTS "+ident+" WITH (FORCE)").ReadAll(); err != nil {
			return fmt.Errorf("drop database %s: %w", name, err)
		}
		return nil
	}
	res, err = c.Exec(ctx, "SELECT 1 FROM pg_database WHERE datname = "+literal).ReadAll()
	if err != nil {
		return fmt.Errorf("drop database %s: %w", name, err)
	}
	if len(res) == 0 || len(res[0].Rows) == 0 {
		return nil
	}
	var errs []error
	if _, err := c.Exec(ctx, "ALTER DATABASE "+ident+" ALLOW_CONNECTIONS false").ReadAll(); err != nil {
		errs = append(errs, fmt.Errorf("refuse new connections to %s: %w", name, err))
	}
	for attempt := 0; ; attempt++ {
		if _, err := c.Exec(ctx, "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = "+literal+
			" AND pid <> pg_backend_pid()").ReadAll(); err != nil {
			errs = append(errs, fmt.Errorf("terminate sessions on %s: %w", name, err))
		}
		_, err := c.Exec(ctx, "DROP DATABASE IF EXISTS "+ident).ReadAll()
		if err == nil {
			return nil
		}
		var pgErr *pgconn.PgError
		// 55006 object_in_use: a terminated session had not exited yet.
		if !errors.As(err, &pgErr) || pgErr.Code != "55006" || attempt >= 20 || ctx.Err() != nil {
			return errors.Join(append(errs, fmt.Errorf("drop database %s: %w", name, err))...)
		}
		select {
		case <-ctx.Done():
		case <-time.After(250 * time.Millisecond):
		}
	}
}

// untar extracts a tar stream into dir, refusing paths that escape it and links.
func untar(r io.Reader, dir string) error {
	tr := tar.NewReader(r)
	for {
		h, err := tr.Next()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		name := filepath.Clean(h.Name)
		if filepath.IsAbs(name) || name == ".." || strings.HasPrefix(name, "../") {
			return fmt.Errorf("unsafe path in archive: %q", h.Name)
		}
		p := filepath.Join(dir, name)
		switch h.Typeflag {
		case tar.TypeDir:
			if err := os.MkdirAll(p, 0o700); err != nil {
				return err
			}
		case tar.TypeReg:
			if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
				return err
			}
			f, err := os.OpenFile(p, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
			if err != nil {
				return err
			}
			_, err = io.Copy(f, tr)
			if cerr := f.Close(); err == nil {
				err = cerr
			}
			if err != nil {
				return err
			}
		case tar.TypeSymlink:
			// pg_basebackup writes pg_wal as a directory in tar mode; tablespace links are refused.
			return fmt.Errorf("symlink %q in archive is not supported (tablespaces)", h.Name)
		}
	}
}

// dataDirMajor reads the major version of an extracted PostgreSQL data directory (PG_VERSION).
func dataDirMajor(dir string) (int, error) {
	b, err := os.ReadFile(filepath.Join(dir, "PG_VERSION"))
	if err != nil {
		return 0, fmt.Errorf("base backup has no readable PG_VERSION: %w", err)
	}
	major := pgMajor(strings.TrimSpace(string(b)))
	if major == 0 {
		return 0, fmt.Errorf("base backup has an invalid PG_VERSION %q", strings.TrimSpace(string(b)))
	}
	return major, nil
}

// stagePGDataDir creates the directory a PostgreSQL base backup is extracted into and returns publish,
// which turns it into target. A missing target is staged next to it (in its parent) and published with
// one rename. An existing empty target is often a mount point of its own: a stage in the parent would fill
// the parent file system, and renaming it onto the target fails only after the whole extract (os.Rename
// refuses an existing directory; across file systems it is EXDEV, on a mount point EBUSY).
// It is staged inside the target instead and its entries are moved up, PG_VERSION last (PostgreSQL does
// not start on a directory without it); a failed publish removes what it moved, so the target is left
// empty, and the stage is removed by the caller.
func stagePGDataDir(target string) (stage string, publish func() error, err error) {
	st, err := os.Lstat(target)
	switch {
	case err == nil && !st.IsDir():
		return "", nil, fmt.Errorf("target path %s is not a directory", target)
	case err == nil:
		entries, err := os.ReadDir(target)
		if err != nil {
			return "", nil, err
		}
		if len(entries) > 0 {
			return "", nil, fmt.Errorf("target directory %s is not empty; restores never overwrite", target)
		}
		stage, err := os.MkdirTemp(target, ".strand-restore-*")
		if err != nil {
			return "", nil, err
		}
		return stage, func() error { return publishInto(stage, target) }, nil
	case !errors.Is(err, os.ErrNotExist):
		return "", nil, err
	}
	parent := filepath.Dir(target)
	if err := os.MkdirAll(parent, 0o700); err != nil {
		return "", nil, err
	}
	stage, err = os.MkdirTemp(parent, ".strand-restore-*")
	if err != nil {
		return "", nil, err
	}
	return stage, func() error { return os.Rename(stage, target) }, nil
}

// publishInto moves the entries of stage (a directory inside target) into target, gives target the
// permissions PostgreSQL requires of a data directory (0700) and removes stage.
func publishInto(stage, target string) (err error) {
	entries, err := os.ReadDir(stage)
	if err != nil {
		return err
	}
	sort.SliceStable(entries, func(i, j int) bool { return entries[j].Name() == "PG_VERSION" && entries[i].Name() != "PG_VERSION" })
	var moved []string
	defer func() {
		if err != nil {
			for _, name := range moved {
				_ = os.RemoveAll(filepath.Join(target, name))
			}
		}
	}()
	for _, entry := range entries {
		if err := os.Rename(filepath.Join(stage, entry.Name()), filepath.Join(target, entry.Name())); err != nil {
			return err
		}
		moved = append(moved, entry.Name())
	}
	if err := os.Remove(stage); err != nil {
		return err
	}
	return os.Chmod(target, 0o700)
}

func (e *Env) restorePGBase(ctx context.Context, plan RestorePlan, t RestoreTarget) error {
	base := plan.Base()
	if t.Dir == "" || !filepath.IsAbs(t.Dir) {
		return errors.New("--target-dir must be an absolute path")
	}
	target := filepath.Clean(t.Dir)
	stage, publish, err := stagePGDataDir(target)
	if err != nil {
		return err
	}
	defer os.RemoveAll(stage)
	body, err := e.openRecord(ctx, base)
	if err != nil {
		return err
	}
	err = untar(body, stage)
	if err == nil {
		// The tar end marker can precede EOF of the verified payload.
		_, err = io.Copy(io.Discard, body)
	}
	if cerr := body.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return fmt.Errorf("extract base backup: %w", err)
	}
	if len(plan.Logs) == 0 {
		if err := publish(); err != nil {
			return fmt.Errorf("publish restored data directory: %w", err)
		}
		e.logf("restore: base backup extracted to %s (consistent at its end LSN %s); start PostgreSQL on it", t.Dir, base.EndPosition.LSN)
		return nil
	}
	// recovery.signal and recovery settings in postgresql.auto.conf exist from PostgreSQL 12; older servers
	// would ignore them (and need recovery.conf).
	major, err := dataDirMajor(stage)
	if err != nil {
		return err
	}
	if major < 12 {
		return fmt.Errorf("point-in-time recovery of PostgreSQL %d is not supported (Strand configures recovery for "+
			"PostgreSQL 12 and newer); restore the base backup without a target time and configure recovery.conf manually", major)
	}
	walDir := filepath.Join(stage, "strand_wal")
	if err := os.MkdirAll(walDir, 0o700); err != nil {
		return err
	}
	segments, err := e.stageLogs(ctx, plan.Logs, walDir, func(l backup.Record) string { return l.Details["segment"] })
	if err != nil {
		return err
	}
	if major == 12 && plan.Target != nil {
		// PostgreSQL 12 promotes without an error when recovery runs out of WAL before the target.
		from, err := ParseLSN(base.EndPosition.LSN)
		if err != nil {
			return fmt.Errorf("base backup %s has no valid end LSN: %w", base.ID, err)
		}
		res, err := walReachesTarget(segments, from, *plan.Target)
		if err != nil {
			return fmt.Errorf("read staged WAL: %w", err)
		}
		if !res.Reached {
			return fmt.Errorf("the archived WAL does not reach the target time %s (%s): PostgreSQL 12 would end recovery "+
				"early and promote without an error, so the restore was stopped; choose an earlier target or wait until "+
				"WAL with a later transaction is archived", plan.Target.UTC().Format(time.RFC3339Nano), res)
		}
		e.logf("restore: staged WAL reaches the target (%s)", res)
	}
	f, err := os.OpenFile(filepath.Join(stage, "postgresql.auto.conf"), os.O_APPEND|os.O_WRONLY|os.O_CREATE, 0o600)
	if err != nil {
		return err
	}
	conf := "\n# added by strand backup restore\nrestore_command = 'cp strand_wal/%f \"%p\"'\nrecovery_target_action = 'promote'\n"
	if timeline, err := strconv.ParseUint(base.Details["timeline"], 10, 32); err == nil && timeline > 0 {
		conf += fmt.Sprintf("recovery_target_timeline = '%d'\n", timeline)
	}
	if plan.Target != nil {
		conf += "recovery_target_time = '" + plan.Target.UTC().Format("2006-01-02 15:04:05.999999") + "+00'\n"
	}
	if _, err := f.WriteString(conf); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(stage, "recovery.signal"), nil, 0o600); err != nil {
		return err
	}
	if err := publish(); err != nil {
		return fmt.Errorf("publish restored data directory: %w", err)
	}
	e.logf("restore: data directory %s prepared with %d WAL segment(s); start PostgreSQL to attempt recovery to %v and verify it reaches the requested target", t.Dir, len(plan.Logs), plan.Target)
	return nil
}

// recheckMongoTarget: đích vẫn như lúc preflight (before) ngay trước khi mongorestore ghi.
func recheckMongoTarget(ctx context.Context, client *mongo.Client, t RestoreTarget, before []string) error {
	names, err := client.ListDatabaseNames(ctx, bson.D{}, options.ListDatabases().SetAuthorizedDatabases(false))
	if err != nil {
		return errors.New("cannot verify all MongoDB target databases; restore needs listDatabases privileges")
	}
	known := map[string]bool{}
	for _, n := range before {
		known[n] = true
	}
	for _, n := range names {
		if known[n] {
			continue
		}
		if t.Deployment || n == t.Database {
			return fmt.Errorf("MongoDB database %q appeared on the target while the restore was being prepared; the target must not be written by other clients during a restore", n)
		}
	}
	return nil
}

// dropMongoRestored drops the databases a failed MongoDB restore created (see restoreMongo). For a deployment
// target only databases that are new since the preflight AND come from the restored archive (created) are
// dropped: another client may create a database on the target meanwhile, and that one is left in place.
func dropMongoRestored(ctx context.Context, client *mongo.Client, t RestoreTarget, existing map[string]bool, created *mongoArchiveDatabases) error {
	var drop []string
	var errs []error
	if t.Deployment {
		names, err := client.ListDatabaseNames(ctx, bson.D{}, options.ListDatabases().SetAuthorizedDatabases(false))
		if err != nil {
			return fmt.Errorf("cleanup failed: cannot list the target deployment to drop the partially restored databases: %w", err)
		}
		for _, name := range names {
			if existing[name] || name == "admin" || name == "config" || name == "local" {
				continue
			}
			if created == nil || !created.has(name) {
				errs = append(errs, fmt.Errorf("cleanup: database %q appeared on the target during the restore but is not part of the restored backup; left in place", name))
				continue
			}
			drop = append(drop, name)
		}
	} else if !existing[t.Database] {
		drop = []string{t.Database}
	}
	for _, name := range drop {
		if err := client.Database(name).Drop(ctx); err != nil {
			errs = append(errs, fmt.Errorf("cleanup failed: database %q created by this restore is left on the target: %w", name, err))
		}
	}
	return errors.Join(errs...)
}

// MongoRestoreDestination returns the endpoint and namespace to confirm,
// without URI credentials or connection options.
func MongoRestoreDestination(uri, database string) (string, error) {
	parsed, err := connstring.ParseAndValidate(uri)
	if err != nil || len(parsed.RawHosts) == 0 {
		return "", errors.New("invalid MongoDB restore URI")
	}
	if database == "" {
		database = "*"
	} else if len(database) > 63 || strings.ContainsAny(database, `\/." $*<>:|?`) || strings.ContainsRune(database, 0) {
		return "", errors.New("invalid MongoDB target database name")
	}
	return parsed.Scheme + "://" + strings.Join(parsed.RawHosts, ",") + "/" + database, nil
}

func (e *Env) restoreMongo(ctx context.Context, plan RestorePlan, t RestoreTarget) (err error) {
	base := plan.Base()
	pitr := len(plan.Logs) > 0 || plan.Target != nil
	if pitr && (!t.Deployment || plan.Target == nil || !pitrBase(base)) {
		return errors.New("MongoDB point-in-time restore requires a whole deployment and a verified embedded oplog boundary")
	}
	dbs := base.Details["databases"]
	if t.Dir != "" || (t.Deployment && t.Database != "") || (!t.Deployment && t.Database == "") {
		return errors.New("MongoDB restore requires exactly one database or explicit deployment target")
	}
	if (dbs == "") != t.Deployment {
		return errors.New("whole-deployment MongoDB backups require a deployment target; single-database backups require a database target")
	}

	if dbs == "" && len(t.Objects) > 0 {
		return errors.New("partial restore is not supported for whole-deployment MongoDB backups")
	}

	if base.Details["objects"] != "" && len(t.Objects) > 0 {
		knownColls := strings.Split(base.Details["objects"], ",")
		knownMap := map[string]bool{}
		for _, k := range knownColls {
			knownMap[k] = true
		}
		for _, obj := range t.Objects {
			if !knownMap[obj] {
				return fmt.Errorf("collection %q not found in backup", obj)
			}
		}
	}

	uri, err := MongoURI(e.Getenv, t.Conn)
	if err != nil {
		return err
	}
	if _, err := MongoRestoreDestination(uri, t.Database); err != nil {
		return err
	}
	client, err := connectBackupMongo(uri, t.Conn)
	if err != nil {
		return errors.New("invalid MongoDB target connection")
	}
	defer client.Disconnect(context.WithoutCancel(ctx))
	databaseNames, err := client.ListDatabaseNames(ctx, bson.D{}, options.ListDatabases().SetAuthorizedDatabases(false))
	if err != nil {
		return errors.New("cannot verify all MongoDB target databases; restore needs listDatabases privileges")
	}
	for _, name := range databaseNames {
		if t.Deployment {
			if name != "admin" && name != "config" && name != "local" {
				return fmt.Errorf("MongoDB target deployment contains database %q; restore needs an empty deployment", name)
			}
		} else if name == t.Database {
			return fmt.Errorf("MongoDB target database %q already exists; restores never overwrite", name)
		}
	}
	cfg := map[string]string{"mongo.yaml": "uri: " + strconv.Quote(uri) + "\n"}
	args := []string{"--config={dir}/mongo.yaml", "--archive", "--stopOnError"}

	if t.Threads > 0 {
		args = append(args, fmt.Sprintf("--numParallelCollections=%d", t.Threads))
		workers := t.Threads / 2
		if workers < 1 {
			workers = 1
		}
		args = append(args, fmt.Sprintf("--numInsertionWorkersPerCollection=%d", workers))
	}

	if !t.Deployment {
		if len(t.Objects) > 0 {
			for _, obj := range t.Objects {
				args = append(args, fmt.Sprintf("--nsInclude=%s.%s", dbs, obj))
			}
		}
		args = append(args, "--nsFrom="+dbs+".*", "--nsTo="+t.Database+".*")
	} else {
		args = append(args, "--oplogReplay")
	}
	inv := Invocation{Tool: "mongorestore", Args: args, Files: cfg}
	if err := addNativeMongoTLS(&inv, t.Conn); err != nil {
		return err
	}
	var continuation *os.File
	var anchor bson.Timestamp
	if pitr {
		cutoff, err := mongoRecoveryCutoff(*plan.Target)
		if err != nil {
			return err
		}
		anchor, _ = ParseOplogTS(base.EndPosition.OplogTS)
		if anchor.Compare(cutoff) >= 0 {
			return errors.New("MongoDB base already contains writes at or after the requested second")
		}
		dir, err := e.tmpDir()
		if err != nil {
			return err
		}
		defer os.RemoveAll(dir)
		continuation, err = os.CreateTemp(dir, "oplog-*.bson")
		if err != nil {
			return err
		}
		defer continuation.Close()
		if err := e.stageMongoContinuation(ctx, plan, continuation, anchor, cutoff); err != nil {
			return err
		}
		if _, err := continuation.Seek(0, io.SeekStart); err != nil {
			return err
		}
	}
	body, err := e.openRecord(ctx, base)
	if err != nil {
		return err
	}
	defer body.Close()
	// Kiểm lại ngay trước khi ghi: chuẩn bị (tải oplog PITR, mở payload) có thể lâu, và một database mới xuất
	// hiện trong lúc đó không thuộc restore này. Từ chối thay vì để bước dọn sau lỗi có thể xóa nó.
	if err := recheckMongoTarget(ctx, client, t, databaseNames); err != nil {
		return err
	}
	// From here on mongorestore may write. On failure or cancellation drop what this restore created, like
	// the MySQL and PostgreSQL restores do: the target database, or the databases of the (verified empty)
	// target deployment that are new AND come from the archive mongorestore read (created). The archive is
	// teed to a parser before mongorestore sees a byte, so created covers everything it could have written.
	existing := map[string]bool{}
	for _, name := range databaseNames {
		existing[name] = true
	}
	var created *mongoArchiveDatabases
	var teeDone chan struct{}
	var teeW *io.PipeWriter
	defer func() {
		if teeW != nil {
			_ = teeW.Close()
			<-teeDone
		}
		if err == nil {
			return
		}
		cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
		defer cancel()
		if cerr := dropMongoRestored(cctx, client, t, existing, created); cerr != nil {
			err = errors.Join(err, cerr)
		}
	}()
	tee := func(in io.Reader) io.Reader {
		if !t.Deployment {
			return in
		}
		created = &mongoArchiveDatabases{}
		pr, pw := io.Pipe()
		teeW, teeDone = pw, make(chan struct{})
		go func() {
			defer close(teeDone)
			created.collect(pr)
		}()
		return io.TeeReader(in, pw)
	}
	var input io.Reader = body
	var rewriteDone chan error
	if pitr {
		r, w := io.Pipe()
		defer r.Close()
		input = tee(r)
		rewriteDone = make(chan error, 1)
		go func() {
			_, err := streamMongoArchive(body, w, anchor, func(out io.Writer) error {
				_, err := io.Copy(out, continuation)
				return err
			})
			_ = w.CloseWithError(err)
			rewriteDone <- err
		}()
		err = e.runTool(ctx, inv, input)
		_ = r.Close()
		if err != nil {
			_ = body.Close()
		}
		if rewriteErr := <-rewriteDone; err == nil {
			err = rewriteErr
		}
	} else {
		err = e.runTool(ctx, inv, tee(input))
	}
	if err != nil {
		return fmt.Errorf("mongorestore: %w", err)
	}
	return nil
}
