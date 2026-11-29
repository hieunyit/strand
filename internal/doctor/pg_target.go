package doctor

import (
	"context"
	"fmt"
	"sort"
	"strings"

	"strand/internal/model"
)

// pgTarget checks the privileges the strand user needs on a PostgreSQL target (USAGE.md 4.3): CONNECT
// and TEMPORARY on the database (the writer stages batches in temp tables), USAGE on every target schema,
// CREATE where tables are created (create_schema: auto, checkpoint tables _strand_* not created yet), and
// SELECT, INSERT, UPDATE, DELETE on every target table that exists. Missing privileges used to show up
// only when sync failed.
func (d *run) pgTarget(ctx context.Context) {
	var user, dbName, cur string
	if err := d.dst.QueryRowContext(ctx, "SELECT current_user, current_database(), coalesce(current_schema(), '')").Scan(&user, &dbName, &cur); err != nil {
		d.fail("target_privileges", "target", err, "")
		return
	}
	qUser := quoteIdent(user)
	has := func(q string, args ...any) (bool, error) {
		var ok bool
		err := d.dst.QueryRowContext(ctx, q, args...).Scan(&ok)
		return ok, err
	}
	for _, p := range []string{"CONNECT", "TEMPORARY"} {
		ok, err := has("SELECT has_database_privilege(current_database(), $1)", p)
		if err != nil {
			d.fail("target_privileges", "target", err, "")
			return
		}
		if !ok {
			d.c.Errorf("target_privilege_missing", "target", fmt.Sprintf("the target user %s lacks %s on database %s (apply stages batches in temporary tables)", user, p, dbName),
				fmt.Sprintf("GRANT %s ON DATABASE %s TO %s;", p, quoteIdent(dbName), qUser))
		}
	}

	createAuto := d.cfg.Bootstrap.CreateSchemaAuto()
	schemas := map[string]bool{}
	var tables []model.TableID
	for _, id := range d.ids {
		t := d.mapTarget(id)
		schemas[t.Schema] = true
		tables = append(tables, t)
	}
	names := make([]string, 0, len(schemas))
	for s := range schemas {
		names = append(names, s)
	}
	sort.Strings(names)
	for _, s := range names {
		var exists bool
		if err := d.dst.QueryRowContext(ctx, "SELECT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = $1)", s).Scan(&exists); err != nil {
			d.fail("target_privileges", "target", err, "")
			return
		}
		if !exists {
			if createAuto {
				if ok, err := has("SELECT has_database_privilege(current_database(), 'CREATE')"); err == nil && !ok {
					d.c.Errorf("target_privilege_missing", "target", fmt.Sprintf("schema %s does not exist on the target and the target user %s cannot create it (CREATE on database %s)", s, user, dbName),
						fmt.Sprintf("CREATE SCHEMA %s AUTHORIZATION %s;  -- or GRANT CREATE ON DATABASE %s TO %s;", quoteIdent(s), qUser, quoteIdent(dbName), qUser))
				}
			}
			continue
		}
		need := []string{"USAGE"}
		if createAuto {
			need = append(need, "CREATE")
		}
		for _, p := range need {
			ok, err := has("SELECT has_schema_privilege($1, $2)", s, p)
			if err != nil {
				d.fail("target_privileges", "target", err, "")
				return
			}
			if !ok {
				why := "read and write the target tables"
				if p == "CREATE" {
					why = "create missing target tables (bootstrap.create_schema: auto)"
				}
				d.c.Errorf("target_privilege_missing", s, fmt.Sprintf("the target user %s lacks %s on schema %s (%s)", user, p, s, why),
					fmt.Sprintf("GRANT %s ON SCHEMA %s TO %s;", p, quoteIdent(s), qUser))
			}
		}
	}

	// Checkpoint tables are created unqualified, in the first schema of search_path.
	var ckpt bool
	if err := d.dst.QueryRowContext(ctx, "SELECT to_regclass('_strand_checkpoint') IS NOT NULL").Scan(&ckpt); err != nil {
		d.fail("target_privileges", "target", err, "")
		return
	}
	if !ckpt {
		if cur == "" {
			d.c.Errorf("target_privilege_missing", "target", fmt.Sprintf("the target user %s has no schema in search_path to create the checkpoint tables _strand_* in", user),
				fmt.Sprintf("ALTER ROLE %s SET search_path = <schema>;", qUser))
		} else if ok, err := has("SELECT has_schema_privilege($1, 'CREATE')", cur); err == nil && !ok {
			d.c.Errorf("target_privilege_missing", cur, fmt.Sprintf("the target user %s cannot create the checkpoint tables _strand_* in schema %s", user, cur),
				fmt.Sprintf("GRANT CREATE ON SCHEMA %s TO %s;", quoteIdent(cur), qUser))
		}
	} else {
		tables = append(tables, model.TableID{Schema: cur, Table: "_strand_checkpoint"}, model.TableID{Schema: cur, Table: "_strand_worker_delta"}, model.TableID{Schema: cur, Table: "_strand_pipeline"})
	}

	missing := map[string][]string{} // privilege list -> tables
	for _, t := range tables {
		var oid *string
		qualified := quoteIdent(t.Schema) + "." + quoteIdent(t.Table)
		if err := d.dst.QueryRowContext(ctx, "SELECT to_regclass($1)::text", qualified).Scan(&oid); err != nil {
			d.fail("target_privileges", "target", err, "")
			return
		}
		if oid == nil {
			continue // not created yet: create_schema / validate report it
		}
		var lack []string
		for _, p := range []string{"SELECT", "INSERT", "UPDATE", "DELETE"} {
			ok, err := has("SELECT has_table_privilege($1, $2)", qualified, p)
			if err != nil {
				d.fail("target_privileges", "target", err, "")
				return
			}
			if !ok {
				lack = append(lack, p)
			}
		}
		if len(lack) > 0 {
			k := strings.Join(lack, ", ")
			missing[k] = append(missing[k], qualified)
		}
	}
	keys := make([]string, 0, len(missing))
	for k := range missing {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		ts := missing[k]
		shown := ts
		if len(shown) > 10 {
			shown = append(append([]string{}, ts[:10]...), fmt.Sprintf("… (%d tables)", len(ts)))
		}
		d.c.Errorf("target_privilege_missing", "target", fmt.Sprintf("the target user %s lacks %s on %s", user, k, strings.Join(shown, ", ")),
			fmt.Sprintf("GRANT %s ON %s TO %s;", k, strings.Join(ts, ", "), qUser))
	}
}

func quoteIdent(s string) string { return `"` + strings.ReplaceAll(s, `"`, `""`) + `"` }
