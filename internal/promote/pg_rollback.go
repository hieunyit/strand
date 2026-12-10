package promote

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"maps"
	"time"
)

// Promote rollback on PostgreSQL.
//
// Target write counters: pg_stat_user_tables n_tup_ins + n_tup_upd + n_tup_del per table, and the table's
// relfilenode (TRUNCATE and rewrites give a new one without counting rows). Rolled-back rows count too
// (conservative). A backend that flushed less than a second ago holds its next counters for up to
// PGSTAT_IDLE_INTERVAL (10 s), and an exiting backend flushes at once; so a reading is only taken once the
// counters have not changed for pgStatsQuiet. The counters prove nothing after a server restart or a
// statistics reset.

// The counters must stay unchanged for pgStatsQuiet (> PGSTAT_IDLE_INTERVAL); give up after pgStatsSettleMax.
var (
	pgStatsSampleEvery = time.Second
	pgStatsQuiet       = 11 * time.Second
	pgStatsSettleMax   = 90 * time.Second
)

type pgCounters struct {
	rows    map[string]int64
	created map[string]string
}

func (d *PGTargetDriver) readPGCounters(ctx context.Context) (pgCounters, error) {
	c := pgCounters{rows: map[string]int64{}, created: map[string]string{}}
	rows, err := d.db.QueryContext(ctx, `SELECT s.schemaname || '.' || s.relname, s.n_tup_ins + s.n_tup_upd + s.n_tup_del,
			pg_relation_filenode(s.relid)::text
		FROM pg_stat_user_tables s
		WHERE s.relname NOT LIKE '\_strand%'`)
	if err != nil {
		return c, fmt.Errorf("read pg_stat_user_tables: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var t string
		var n int64
		var node sql.NullString
		if err := rows.Scan(&t, &n, &node); err != nil {
			return c, err
		}
		c.rows[t] = n
		c.created[t] = node.String
	}
	return c, rows.Err()
}

// settledPGCounters reads the counters until they have not changed for pgStatsQuiet.
func (d *PGTargetDriver) settledPGCounters(ctx context.Context) (pgCounters, error) {
	prev, err := d.readPGCounters(ctx)
	if err != nil {
		return prev, err
	}
	start := time.Now()
	quietSince := start
	for {
		select {
		case <-ctx.Done():
			return prev, ctx.Err()
		case <-time.After(pgStatsSampleEvery):
		}
		cur, err := d.readPGCounters(ctx)
		if err != nil {
			return cur, err
		}
		if !maps.Equal(prev.rows, cur.rows) || !maps.Equal(prev.created, cur.created) {
			quietSince = time.Now()
		}
		prev = cur
		if time.Since(quietSince) >= pgStatsQuiet {
			return cur, nil
		}
		if time.Since(start) > pgStatsSettleMax {
			return cur, fmt.Errorf("table statistics kept changing for %s (something is still writing the target)", pgStatsSettleMax)
		}
	}
}

func (d *PGTargetDriver) pgInstance(ctx context.Context) (started time.Time, statsReset string, err error) {
	var reset sql.NullString
	err = d.db.QueryRowContext(ctx, `SELECT pg_postmaster_start_time(),
		(SELECT stats_reset::text FROM pg_stat_database WHERE datname = current_database())`).Scan(&started, &reset)
	return started.UTC(), reset.String, err
}

// WriteBaseline records the target's table write counters (promote step 5, before writes open).
func (d *PGTargetDriver) WriteBaseline(ctx context.Context) (WriteBaseline, error) {
	b := WriteBaseline{Engine: "postgres"}
	if d.db == nil {
		return b, fmt.Errorf("target db not configured")
	}
	var err error
	if b.StartedAt, b.StatsReset, err = d.pgInstance(ctx); err != nil {
		return b, err
	}
	c, err := d.settledPGCounters(ctx)
	if err != nil {
		return b, err
	}
	b.Tables, b.Created = c.rows, c.created
	return b, nil
}

// WritesSince lists the tables written since the baseline.
func (d *PGTargetDriver) WritesSince(ctx context.Context, base WriteBaseline) (WriteReport, error) {
	started, reset, err := d.pgInstance(ctx)
	if err != nil {
		return WriteReport{}, err
	}
	if !started.Equal(base.StartedAt) {
		return WriteReport{Unprovable: "the target restarted since promote (its statistics may have been lost)"}, nil
	}
	if reset != base.StatsReset {
		return WriteReport{Unprovable: "the target statistics were reset since promote (pg_stat_reset)"}, nil
	}
	c, err := d.settledPGCounters(ctx)
	if err != nil {
		return WriteReport{}, err
	}
	r := DiffWriteCounters(base.Tables, c.rows)
	return diffCreated(r, base.Created, c.created), nil
}

// QuiesceWrites ends the application roles' sessions: REVOKE applies to their next statement, so a
// transaction that already wrote could still commit after HoldReadOnly.
func (d *PGTargetDriver) QuiesceWrites(ctx context.Context) error {
	for _, role := range d.appRoles {
		if _, err := d.db.ExecContext(ctx, `SELECT pg_terminate_backend(pid) FROM pg_stat_activity
			WHERE usename = $1 AND pid <> pg_backend_pid() AND backend_type = 'client backend'`, role); err != nil {
			return fmt.Errorf("terminate sessions of %s: %w", role, err)
		}
	}
	deadline := time.Now().Add(30 * time.Second)
	for {
		var n int
		if err := d.db.QueryRowContext(ctx, `SELECT count(*) FROM pg_stat_activity
			WHERE usename = ANY($1::text[]) AND backend_type = 'client backend'`, d.appRoles).Scan(&n); err != nil {
			return err
		}
		if n == 0 {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("%d session(s) of the application role(s) did not end", n)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// Unfence lifts the promote fence: ALTER SYSTEM RESET default_transaction_read_only (reloaded), and LOGIN
// back for the application roles the fence set NOLOGIN. With the fence record (UseFenceRecord), exactly the
// recorded roles that could log in before promote get LOGIN; roles that were NOLOGIN before stay so, even
// when given in --source-app-roles. Declared roles absent from the record (promote by an older Strand) get
// LOGIN as before.
func (d *PGSourceDriver) Unfence(ctx context.Context) error {
	d.lastLogins = SourceLogins{}
	if !d.reachable || d.db == nil {
		return fmt.Errorf("source db unreachable")
	}
	rec, err := d.loadRecord(ctx)
	if err != nil {
		return fmt.Errorf("unfence source: %w", err)
	}
	var logins SourceLogins
	var restore []string
	if rec != nil {
		for _, r := range rec.Roles {
			if r.CanLogin {
				restore = append(restore, r.Name)
			} else {
				logins.KeptNoLogin = append(logins.KeptNoLogin, r.Name)
			}
		}
	}
	for _, role := range d.appRoles {
		if _, ok := rec.role(role); !ok {
			restore = append(restore, role)
		}
	}
	logins.Unknown = rec == nil && len(d.appRoles) == 0
	// The server default is read-only: a session of its own that writes, dropped from the pool afterwards.
	conn, err := d.db.Conn(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Raw(func(any) error { return driver.ErrBadConn }); _ = conn.Close() }()
	if _, err := conn.ExecContext(ctx, "SET default_transaction_read_only = off"); err != nil {
		return err
	}
	for _, role := range restore {
		if _, err := conn.ExecContext(ctx, "ALTER ROLE "+quoteIdent(role)+" LOGIN"); err != nil {
			return fmt.Errorf("unfence source: ALTER ROLE %s LOGIN: %w", role, err)
		}
		logins.Restored = append(logins.Restored, role)
	}
	var before string
	if err := conn.QueryRowContext(ctx, "SELECT pg_conf_load_time()::text").Scan(&before); err != nil {
		return err
	}
	if _, err := conn.ExecContext(ctx, "ALTER SYSTEM RESET default_transaction_read_only"); err != nil {
		return fmt.Errorf("unfence source: alter system reset default_transaction_read_only: %w", err)
	}
	if _, err := conn.ExecContext(ctx, "SELECT pg_reload_conf()"); err != nil {
		return fmt.Errorf("unfence source: pg_reload_conf: %w", err)
	}
	waitCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	for {
		var reloaded bool
		if err := conn.QueryRowContext(waitCtx, "SELECT pg_conf_load_time() > $1::timestamptz", before).Scan(&reloaded); err != nil {
			return fmt.Errorf("unfence source: confirm configuration reload: %w", err)
		}
		if reloaded {
			break
		}
		select {
		case <-waitCtx.Done():
			return fmt.Errorf("unfence source: configuration reload: %w", waitCtx.Err())
		case <-time.After(20 * time.Millisecond):
		}
	}
	if rec != nil && d.record != nil {
		rec.Lifted = true
		if err := d.record.SaveFenceRecord(ctx, d.recordID, *rec); err != nil {
			return fmt.Errorf("unfence source: the fence is lifted but recording it failed: %w", err)
		}
	}
	d.lastLogins = logins
	return nil
}
