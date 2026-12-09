package mysqlver

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	drivermysql "github.com/go-sql-driver/mysql"

	"strand/internal/exitcode"
)

// CheckReplicaUpdates refuses a source that is itself a replica and does not write what it replicates to
// its own binlog (log_replica_updates / log_slave_updates OFF). Strand reads that binlog, so every change
// arriving from the upstream server would be applied to the source and never reach the target: the target
// silently diverges. A server with no replication configured is fine whatever the setting.
//
// warning is set when the replication status cannot be read in full (MariaDB 10.5+ without SLAVE MONITOR):
// the check then falls back to Slaves_running, which does not see a stopped replication connection.
func CheckReplicaUpdates(ctx context.Context, db *sql.DB) (warning string, err error) {
	name, on, err := replicaUpdatesVar(ctx, db)
	if err != nil {
		return "", err
	}
	if on {
		return "", nil
	}
	v, err := Cached(ctx, db)
	if err != nil {
		return "", err
	}
	channels, running, err := replicaChannels(ctx, db, v)
	if isAccessDenied(err) && v.IsMariaDB() {
		var vname string
		var slaves int
		if e := db.QueryRowContext(ctx, "SHOW GLOBAL STATUS LIKE 'Slaves_running'").Scan(&vname, &slaves); e == nil && slaves > 0 {
			channels, running = slaves, slaves
		}
		warning = fmt.Sprintf("the strand user cannot read the replication status (%v) and %s is OFF: a stopped replication connection on the source cannot be seen; "+
			"grant SLAVE MONITOR ON *.* to the strand user so validate can tell whether the source is a replica", err, name)
		err = nil
	}
	if err != nil {
		if isAccessDenied(err) {
			return "", exitcode.New(exitcode.ErrBinlogConfigInvalid, exitcode.Rejected, fmt.Sprintf(
				"%s is OFF on the source and the strand user cannot read the replication status (%v): grant REPLICATION CLIENT ON *.* to the strand user so Strand can tell whether the source is a replica", name, err), err)
		}
		return "", fmt.Errorf("read source replication status: %w", err)
	}
	if channels == 0 {
		return warning, nil
	}
	if running == 0 {
		// Configured but stopped (a promoted former replica after RESET SLAVE without ALL): nothing arrives
		// now, but starting it again would bring changes Strand never sees.
		w := fmt.Sprintf("the source has %d stopped replication connection(s) and %s=OFF: if replication is started again, the changes it brings are not written to "+
			"the source's binlog and never reach the target; remove the configuration (RESET %s ALL) or set %s=ON", channels, name, resetWord(v), name)
		if warning != "" {
			w = warning + "; " + w
		}
		return w, nil
	}
	return warning, exitcode.New(exitcode.ErrBinlogConfigInvalid, exitcode.Rejected, fmt.Sprintf(
		"the source is a replica (%d replication connection(s) running) with %s=OFF: changes it receives from its upstream server are not written to its binlog, "+
			"so Strand would never see them and the target would silently diverge; set %s=ON in my.cnf and restart the source, "+
			"point the pipeline at the upstream server, or remove the replication configuration (RESET %s ALL) if it is no longer used",
		running, name, name, resetWord(v)), nil)
}

// replicaUpdatesVar reads log_replica_updates (MySQL 8.0.26+) or log_slave_updates (older MySQL, MariaDB).
func replicaUpdatesVar(ctx context.Context, db *sql.DB) (name string, on bool, err error) {
	for _, n := range []string{"log_replica_updates", "log_slave_updates"} {
		var vname, val string
		e := db.QueryRowContext(ctx, "SHOW GLOBAL VARIABLES LIKE '"+n+"'").Scan(&vname, &val)
		if e == sql.ErrNoRows {
			continue
		}
		if e != nil {
			return n, false, fmt.Errorf("read source %s: %w", n, e)
		}
		return n, val == "1" || strings.EqualFold(val, "ON"), nil
	}
	// Neither variable exists: no server Strand supports lacks both; treat as not logging replica updates.
	return "log_slave_updates", false, nil
}

// replicaChannels counts the replication connections configured on the server and those whose IO or SQL
// thread runs (Yes, or Connecting for the IO thread).
func replicaChannels(ctx context.Context, db *sql.DB, v Version) (channels, running int, err error) {
	var stmts []string
	switch {
	case v.IsMariaDB():
		stmts = []string{"SHOW ALL SLAVES STATUS"} // every named connection (multi-source)
	case v.AtLeast(8, 0, 22):
		stmts = []string{"SHOW REPLICA STATUS", "SHOW SLAVE STATUS"}
	default:
		stmts = []string{"SHOW SLAVE STATUS"}
	}
	for _, q := range stmts {
		channels, running, err = countChannels(ctx, db, q)
		if err == nil {
			return channels, running, nil
		}
		var me *drivermysql.MySQLError
		if !errors.As(err, &me) || me.Number != 1064 { // only a syntax error tries the older statement
			return 0, 0, err
		}
	}
	return 0, 0, err
}

func countChannels(ctx context.Context, db *sql.DB, q string) (channels, running int, err error) {
	rows, err := db.QueryContext(ctx, q)
	if err != nil {
		return 0, 0, err
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		return 0, 0, err
	}
	var threadCols []int
	for i, c := range cols {
		switch strings.ToLower(c) {
		case "slave_io_running", "replica_io_running", "slave_sql_running", "replica_sql_running":
			threadCols = append(threadCols, i)
		}
	}
	vals := make([]sql.RawBytes, len(cols))
	ptrs := make([]any, len(cols))
	for i := range vals {
		ptrs[i] = &vals[i]
	}
	for rows.Next() {
		if err := rows.Scan(ptrs...); err != nil {
			return 0, 0, err
		}
		channels++
		for _, i := range threadCols {
			if st := strings.ToLower(string(vals[i])); st == "yes" || st == "connecting" {
				running++
				break
			}
		}
		if len(threadCols) == 0 {
			running++ // unknown layout: count it as running (refuse rather than miss a live replica)
		}
	}
	return channels, running, rows.Err()
}

func isAccessDenied(err error) bool {
	var me *drivermysql.MySQLError
	// 1227 ER_SPECIFIC_ACCESS_DENIED_ERROR, 1045/1142/1044 other access errors.
	return errors.As(err, &me) && (me.Number == 1227 || me.Number == 1045 || me.Number == 1142 || me.Number == 1044)
}

func resetWord(v Version) string {
	if !v.IsMariaDB() && v.AtLeast(8, 0, 22) {
		return "REPLICA"
	}
	return "SLAVE"
}
