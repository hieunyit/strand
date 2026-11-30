package main

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"

	"strand/internal/validate"
)

// promotePrivCheck is the result of the privilege check of `promote --dry-run`: what the accounts given for
// the cutover lack, before a real run stops half way (the pipeline account usually lacks all of it).
type promotePrivCheck struct {
	Missing []string // the run would fail: dry-run exits 3
	Notes   []string // cannot be decided (roles, unreachable source): printed only
}

// mysqlPromotePrivs: privileges `strand promote` uses on a MySQL server. source: the fence side (set
// super_read_only, or read_only + FLUSH TABLES WITH READ LOCK on servers without it, and KILL of the
// application sessions when appUsers is set). target: read_only / super_read_only (hold and open writes).
func mysqlPromotePrivs(ctx context.Context, db *sql.DB, side string, source, appUsers bool, c *promotePrivCheck) error {
	g, err := validate.ReadGrants(ctx, db)
	if err != nil {
		return err
	}
	var sro sql.NullInt64
	legacy := db.QueryRowContext(ctx, "SELECT @@GLOBAL.super_read_only").Scan(&sro) != nil // 5.5, 5.6, 5.7<5.7.8, MariaDB
	var miss []string
	if legacy {
		if !g.HasGlobal("SUPER") {
			miss = append(miss, "SUPER ON *.* (sets read_only)")
		}
		if source && !g.HasGlobal("RELOAD") {
			miss = append(miss, "RELOAD ON *.* (FLUSH TABLES WITH READ LOCK holds the fence)")
		}
	} else if !g.HasGlobal("SUPER") && !g.HasGlobal("SYSTEM_VARIABLES_ADMIN") {
		if source {
			miss = append(miss, "SYSTEM_VARIABLES_ADMIN (or SUPER) ON *.* (sets super_read_only)")
		} else {
			miss = append(miss, "SYSTEM_VARIABLES_ADMIN (or SUPER) ON *.* (sets read_only / super_read_only)")
		}
	}
	if source && appUsers && !g.HasGlobal("SUPER") && !g.HasGlobal("CONNECTION_ADMIN") {
		miss = append(miss, "CONNECTION_ADMIN (or SUPER) ON *.* (kills the sessions of --source-app-roles)")
	}
	for _, m := range miss {
		msg := fmt.Sprintf("%s account %s lacks %s", side, g.User, m)
		if g.HasRoles {
			c.Notes = append(c.Notes, msg+"; the account has roles whose privileges SHOW GRANTS does not list, so this may be granted through a role")
		} else {
			c.Missing = append(c.Missing, msg)
		}
	}
	return nil
}

// pgPromoteTargetPrivs: ALTER ROLE <app role> SET default_transaction_read_only (CREATEROLE), REVOKE and GRANT
// of the app role's privileges on the tables and sequences of schemas (owner or grant option).
func pgPromoteTargetPrivs(ctx context.Context, db *sql.DB, appRole string, schemas []string, c *promotePrivCheck) error {
	var user string
	var super, createRole bool
	if err := db.QueryRowContext(ctx, `SELECT current_user, rolsuper, rolcreaterole FROM pg_roles WHERE rolname = current_user`).Scan(&user, &super, &createRole); err != nil {
		return err
	}
	if appRole != "" {
		var exists bool
		if err := db.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = $1)`, appRole).Scan(&exists); err != nil {
			return err
		}
		if !exists {
			c.Missing = append(c.Missing, fmt.Sprintf("target: app role %q does not exist (set --app-role to the role the application writes with)", appRole))
		}
	}
	if super {
		return nil
	}
	if !createRole {
		c.Missing = append(c.Missing, fmt.Sprintf("target account %q lacks CREATEROLE (or superuser): ALTER ROLE %s SET default_transaction_read_only", user, appRole))
	}
	var n int
	var sample sql.NullString
	if err := db.QueryRowContext(ctx, `SELECT count(*), min(n.nspname || '.' || c.relname)
		FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = ANY($1::text[]) AND c.relkind IN ('r', 'p', 'S')
		  AND NOT pg_has_role(current_user, c.relowner, 'USAGE')
		  AND NOT (CASE WHEN c.relkind = 'S' THEN has_sequence_privilege(c.oid, 'UPDATE WITH GRANT OPTION')
		                ELSE has_table_privilege(c.oid, 'INSERT WITH GRANT OPTION') END)`, schemas).Scan(&n, &sample); err != nil {
		return err
	}
	if n > 0 {
		c.Missing = append(c.Missing, fmt.Sprintf("target account %q neither owns nor holds the grant option on %d table(s)/sequence(s) in %s (e.g. %s): promote revokes and re-grants the app role's write privileges there",
			user, n, strings.Join(schemas, ","), sample.String))
	}
	return nil
}

// pgPromoteSourcePrivs: ALTER SYSTEM SET default_transaction_read_only + pg_reload_conf(), pg_terminate_backend
// of client sessions, ALTER ROLE ... NOLOGIN for --source-app-roles.
func pgPromoteSourcePrivs(ctx context.Context, db *sql.DB, appRoles bool, c *promotePrivCheck) error {
	var user string
	var super, createRole bool
	var version int
	if err := db.QueryRowContext(ctx, `SELECT current_user, rolsuper, rolcreaterole, current_setting('server_version_num')::int FROM pg_roles WHERE rolname = current_user`).Scan(&user, &super, &createRole, &version); err != nil {
		return err
	}
	if super {
		return nil
	}
	if version < 150000 {
		c.Missing = append(c.Missing, fmt.Sprintf("source account %q is not a superuser: ALTER SYSTEM needs one before PostgreSQL 15", user))
	} else {
		var ok bool
		if err := db.QueryRowContext(ctx, `SELECT has_parameter_privilege('default_transaction_read_only', 'ALTER SYSTEM')`).Scan(&ok); err != nil {
			return err
		}
		if !ok {
			c.Missing = append(c.Missing, fmt.Sprintf("source account %q lacks ALTER SYSTEM on default_transaction_read_only (GRANT ALTER SYSTEM ON PARAMETER default_transaction_read_only TO %s)", user, user))
		}
	}
	var reload, signal bool
	if err := db.QueryRowContext(ctx, `SELECT has_function_privilege('pg_reload_conf()', 'EXECUTE'), pg_has_role(current_user, 'pg_signal_backend', 'MEMBER')`).Scan(&reload, &signal); err != nil {
		return err
	}
	if !reload {
		c.Missing = append(c.Missing, fmt.Sprintf("source account %q cannot run pg_reload_conf() (GRANT EXECUTE ON FUNCTION pg_reload_conf() TO %s)", user, user))
	}
	if !signal {
		c.Missing = append(c.Missing, fmt.Sprintf("source account %q is not a member of pg_signal_backend (ends the application sessions)", user))
	}
	if appRoles && !createRole {
		c.Missing = append(c.Missing, fmt.Sprintf("source account %q lacks CREATEROLE: ALTER ROLE ... NOLOGIN for --source-app-roles", user))
	}
	return nil
}

// checkPromotePrivileges runs the checks of both sides. The target must answer (the dry-run reads its promote
// state anyway); an unreachable source is a note: promote then stops for an operator decision (exit 10).
func checkPromotePrivileges(ctx context.Context, targetDB *sql.DB, targetPG bool, sourceDB *sql.DB, sourcePG bool,
	appRole string, schemas []string, sourceAppRoles []string) (*promotePrivCheck, error) {
	c := &promotePrivCheck{}
	var err error
	if targetPG {
		err = pgPromoteTargetPrivs(ctx, targetDB, appRole, schemas, c)
	} else {
		err = mysqlPromotePrivs(ctx, targetDB, "target", false, false, c)
	}
	if err != nil {
		return nil, fmt.Errorf("check target privileges: %w", err)
	}
	if sourceDB == nil {
		c.Notes = append(c.Notes, "no source to fence (--fence not given): promote will stop for an operator decision")
		return c, nil
	}
	sctx, cancel := context.WithTimeout(ctx, 15*time.Second) // the source may be dead (failover)
	defer cancel()
	if sourcePG {
		err = pgPromoteSourcePrivs(sctx, sourceDB, len(sourceAppRoles) > 0, c)
	} else {
		err = mysqlPromotePrivs(sctx, sourceDB, "source", true, len(sourceAppRoles) > 0, c)
	}
	if err != nil {
		c.Notes = append(c.Notes, fmt.Sprintf("source privileges not checked: %v (an unreachable source makes promote stop for an operator decision)", err))
	}
	return c, nil
}
