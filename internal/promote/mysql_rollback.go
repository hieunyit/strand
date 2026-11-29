package promote

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
)

// Promote rollback on MySQL.
//
// Target write counters: performance_schema.table_io_waits_summary_by_table (rows inserted, updated and
// deleted per table, updated as statements run, rolled-back changes included). TRUNCATE is not a row
// operation, so the InnoDB table id (new after TRUNCATE) is recorded too. The counters prove nothing when
// performance_schema is off, when table I/O instrumentation is disabled, when instances were lost
// (performance_schema_max_table_instances), or when the server restarted.

const mysqlWriteCountersQuery = `SELECT t.OBJECT_SCHEMA, t.OBJECT_NAME, t.COUNT_INSERT + t.COUNT_UPDATE + t.COUNT_DELETE
	FROM performance_schema.table_io_waits_summary_by_table t
	WHERE t.OBJECT_TYPE = 'TABLE'
	  AND t.OBJECT_SCHEMA NOT IN ('mysql', 'sys', 'performance_schema', 'information_schema')
	  AND t.OBJECT_NAME NOT LIKE '\_strand%'`

// InnoDB table ids: TRUNCATE recreates the table with a new id (CREATE_TIME does not change). MySQL 8.0+
// has INNODB_TABLES, 5.7 and MariaDB INNODB_SYS_TABLES; both need the PROCESS privilege.
var mysqlTableIDQueries = []string{
	`SELECT NAME, CAST(TABLE_ID AS CHAR) FROM information_schema.INNODB_TABLES WHERE NAME LIKE '%/%'`,
	`SELECT NAME, CAST(TABLE_ID AS CHAR) FROM information_schema.INNODB_SYS_TABLES WHERE NAME LIKE '%/%'`,
}

// mysqlCountersUsable explains why the table write counters cannot be trusted ("" when they can).
func mysqlCountersUsable(ctx context.Context, db *sql.DB) (string, error) {
	var ps int
	if err := db.QueryRowContext(ctx, "SELECT @@performance_schema").Scan(&ps); err != nil {
		return "", err
	}
	if ps == 0 {
		return "performance_schema is OFF on the target", nil
	}
	var instr, consumer string
	if err := db.QueryRowContext(ctx, `SELECT ENABLED FROM performance_schema.setup_instruments WHERE NAME = 'wait/io/table/sql/handler'`).Scan(&instr); err != nil {
		return "", fmt.Errorf("read setup_instruments: %w", err)
	}
	if err := db.QueryRowContext(ctx, `SELECT ENABLED FROM performance_schema.setup_consumers WHERE NAME = 'global_instrumentation'`).Scan(&consumer); err != nil {
		return "", fmt.Errorf("read setup_consumers: %w", err)
	}
	if !strings.EqualFold(instr, "YES") || !strings.EqualFold(consumer, "YES") {
		return "performance_schema table I/O instrumentation is disabled (wait/io/table/sql/handler or global_instrumentation)", nil
	}
	var off int
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM performance_schema.setup_objects
		WHERE OBJECT_TYPE = 'TABLE' AND ENABLED = 'NO'
		  AND OBJECT_SCHEMA NOT IN ('mysql', 'sys', 'performance_schema', 'information_schema')`).Scan(&off); err != nil {
		return "", fmt.Errorf("read setup_objects: %w", err)
	}
	if off > 0 {
		return "performance_schema.setup_objects disables table instrumentation for some schemas", nil
	}
	return "", nil
}

func mysqlStatus(ctx context.Context, db *sql.DB, name string) (int64, error) {
	var n string
	var v int64
	err := db.QueryRowContext(ctx, "SHOW GLOBAL STATUS LIKE '"+name+"'").Scan(&n, &v)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	return v, err
}

func mysqlInstance(ctx context.Context, db *sql.DB) (string, time.Time, error) {
	var id string
	if err := db.QueryRowContext(ctx, "SELECT @@server_uuid").Scan(&id); err != nil {
		// MariaDB has no server_uuid.
		if err := db.QueryRowContext(ctx, "SELECT CONCAT(@@hostname, ':', @@port, '/', @@server_id)").Scan(&id); err != nil {
			return "", time.Time{}, err
		}
	}
	var now int64
	if err := db.QueryRowContext(ctx, "SELECT UNIX_TIMESTAMP()").Scan(&now); err != nil {
		return "", time.Time{}, err
	}
	up, err := mysqlStatus(ctx, db, "Uptime")
	if err != nil {
		return "", time.Time{}, err
	}
	return id, time.Unix(now-up, 0).UTC(), nil
}

// mysqlWriteCounters: "schema.table" → rows written, and "schema.table" → InnoDB table id.
func mysqlWriteCounters(ctx context.Context, db *sql.DB) (map[string]int64, map[string]string, error) {
	counts := map[string]int64{}
	rows, err := db.QueryContext(ctx, mysqlWriteCountersQuery)
	if err != nil {
		return nil, nil, fmt.Errorf("read table_io_waits_summary_by_table: %w", err)
	}
	for rows.Next() {
		var s, t string
		var n int64
		if err := rows.Scan(&s, &t, &n); err != nil {
			rows.Close()
			return nil, nil, err
		}
		counts[s+"."+t] = n
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, nil, err
	}
	created, err := mysqlTableIDs(ctx, db)
	return counts, created, err
}

// mysqlTableIDs: "schema/table" → InnoDB table id, Strand's and system tables excluded.
func mysqlTableIDs(ctx context.Context, db *sql.DB) (map[string]string, error) {
	var lastErr error
	for _, q := range mysqlTableIDQueries {
		rows, err := db.QueryContext(ctx, q)
		if err != nil {
			lastErr = err
			continue
		}
		ids := map[string]string{}
		for rows.Next() {
			var name, id string
			if err := rows.Scan(&name, &id); err != nil {
				rows.Close()
				return nil, err
			}
			schema, table, _ := strings.Cut(name, "/")
			switch schema {
			case "mysql", "sys", "performance_schema", "information_schema":
				continue
			}
			if strings.HasPrefix(table, "_strand") || strings.Contains(table, "#") {
				continue
			}
			ids[schema+"."+table] = id
		}
		err = rows.Err()
		rows.Close()
		return ids, err
	}
	return nil, fmt.Errorf("read InnoDB table ids (the promote user needs PROCESS): %w", lastErr)
}

// WriteBaseline records the target's table write counters (promote step 5, before writes open).
func (d *MySQLTargetDriver) WriteBaseline(ctx context.Context) (WriteBaseline, error) {
	b := WriteBaseline{Engine: "mysql"}
	why, err := mysqlCountersUsable(ctx, d.db)
	if err != nil {
		return b, err
	}
	if why != "" {
		b.Unavailable = why
		return b, nil
	}
	if b.Instance, b.StartedAt, err = mysqlInstance(ctx, d.db); err != nil {
		return b, err
	}
	counts, created, err := mysqlWriteCounters(ctx, d.db)
	if err != nil {
		return b, err
	}
	lost, err := mysqlLost(ctx, d.db)
	if err != nil {
		return b, err
	}
	b.Tables, b.Created, b.Lost = counts, created, lost
	return b, nil
}

func mysqlLost(ctx context.Context, db *sql.DB) (int64, error) {
	a, err := mysqlStatus(ctx, db, "Performance_schema_table_instances_lost")
	if err != nil {
		return 0, err
	}
	h, err := mysqlStatus(ctx, db, "Performance_schema_table_handles_lost")
	return a + h, err
}

// WritesSince lists the tables written since the baseline.
func (d *MySQLTargetDriver) WritesSince(ctx context.Context, base WriteBaseline) (WriteReport, error) {
	why, err := mysqlCountersUsable(ctx, d.db)
	if err != nil {
		return WriteReport{}, err
	}
	if why != "" {
		return WriteReport{Unprovable: why}, nil
	}
	id, started, err := mysqlInstance(ctx, d.db)
	if err != nil {
		return WriteReport{}, err
	}
	if id != base.Instance {
		return WriteReport{Unprovable: fmt.Sprintf("the target is another server than at promote (%s, was %s)", id, base.Instance)}, nil
	}
	if d := started.Sub(base.StartedAt); d > 2*time.Second || d < -2*time.Second {
		return WriteReport{Unprovable: "the target restarted since promote (its write counters restarted from zero)"}, nil
	}
	counts, created, err := mysqlWriteCounters(ctx, d.db)
	if err != nil {
		return WriteReport{}, err
	}
	lost, err := mysqlLost(ctx, d.db)
	if err != nil {
		return WriteReport{}, err
	}
	r := DiffWriteCounters(base.Tables, counts)
	r = diffCreated(r, base.Created, created)
	if lost > base.Lost && r.Unprovable == "" {
		r.Unprovable = "performance_schema lost table instances since promote (raise performance_schema_max_table_instances)"
	}
	return r, nil
}

// UndoCutoverObjects drops the triggers and disables the events --objects-post created on the target.
func (d *MySQLTargetDriver) UndoCutoverObjects(ctx context.Context, triggers, events []string) error {
	for _, t := range triggers {
		if _, err := d.db.ExecContext(ctx, "DROP TRIGGER IF EXISTS "+quoteMySQLQualified(t)); err != nil {
			return fmt.Errorf("drop trigger %s: %w", t, err)
		}
	}
	for _, e := range events {
		if _, err := d.db.ExecContext(ctx, "ALTER EVENT "+quoteMySQLQualified(e)+" DISABLE"); err != nil {
			var me *mysql.MySQLError
			if errors.As(err, &me) && me.Number == 1539 { // ER_EVENT_DOES_NOT_EXIST
				continue
			}
			return fmt.Errorf("disable event %s: %w", e, err)
		}
	}
	return nil
}

// Unfence lifts the promote fence: read_only and super_read_only OFF, and the FLUSH TABLES WITH READ LOCK
// of an old-version fence released when this process holds it.
func (d *MySQLSourceDriver) Unfence(ctx context.Context) error {
	if !d.reachable || d.db == nil {
		return fmt.Errorf("source db unreachable")
	}
	d.ReleaseFence()
	if ver, err := supportsSuperReadOnly(ctx, d.db); err == nil && ver {
		if _, err := d.db.ExecContext(ctx, "SET GLOBAL super_read_only = OFF"); err != nil {
			return fmt.Errorf("unfence source: super_read_only = OFF: %w", err)
		}
	}
	if _, err := d.db.ExecContext(ctx, "SET GLOBAL read_only = OFF"); err != nil {
		return fmt.Errorf("unfence source: read_only = OFF: %w", err)
	}
	return nil
}

func supportsSuperReadOnly(ctx context.Context, db *sql.DB) (bool, error) {
	var v sql.NullString
	err := db.QueryRowContext(ctx, "SELECT @@super_read_only").Scan(&v)
	if err != nil {
		var me *mysql.MySQLError
		if errors.As(err, &me) && me.Number == 1193 { // ER_UNKNOWN_SYSTEM_VARIABLE
			return false, nil
		}
		return false, err
	}
	return true, nil
}

// SourceEventSchedulerOn reports whether the source event scheduler is ON (read before promote turns it off).
func SourceEventSchedulerOn(ctx context.Context, db *sql.DB) (bool, error) {
	var v string
	if err := db.QueryRowContext(ctx, "SELECT @@event_scheduler").Scan(&v); err != nil {
		return false, err
	}
	return strings.EqualFold(v, "ON") || v == "1", nil
}

// RestoreEventScheduler turns the source event scheduler back on.
func (d *MySQLSourceDriver) RestoreEventScheduler(ctx context.Context) error {
	_, err := d.db.ExecContext(ctx, "SET GLOBAL event_scheduler = ON")
	return err
}
