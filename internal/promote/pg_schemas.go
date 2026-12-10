package promote

import (
	"context"
	"database/sql"
	"fmt"
	"path"
	"sort"
	"strings"
)

// PipelineTargetSchemas derives the PostgreSQL target schemas that hold a pipeline's tables, for promote
// and promote rollback run with the pipeline config (-c) and without --schemas. A source table s.t lands
// in target schema s (MySQL: the database name) unless tables.rename maps it elsewhere, so the schemas
// are:
//   - the schema part of each tables.include pattern: a literal name as is, a glob matched against the
//     schemas that exist on the target;
//   - the schema of every tables.rename target;
//   - the schema of every table added at runtime (`snapshot add`, recorded in _strand_added_table);
//
// minus the schemas a tables.exclude pattern "<schema>.*" removes entirely. Only schemas that exist on
// the target are returned (sorted); missing lists the derived names that do not exist there. An empty
// result means the schemas could not be derived: the caller falls back to public.
func PipelineTargetSchemas(ctx context.Context, db *sql.DB, pipelineID string, include, exclude []string, rename map[string]string) (schemas, missing []string, err error) {
	existing := map[string]bool{}
	rows, err := db.QueryContext(ctx, `SELECT nspname FROM pg_namespace
		WHERE nspname NOT LIKE 'pg\_%' AND nspname <> 'information_schema'`)
	if err != nil {
		return nil, nil, fmt.Errorf("list target schemas: %w", err)
	}
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			rows.Close()
			return nil, nil, err
		}
		existing[s] = true
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, nil, err
	}

	want := map[string]bool{}
	addLiteral := func(s string) {
		if s != "" {
			want[s] = true
		}
	}
	for _, p := range include {
		p = strings.TrimSpace(p)
		schemaPat, _, hasDot := strings.Cut(p, ".")
		if !hasDot {
			// No schema part: the glob is matched against "schema.table" as a whole, so any schema may match.
			if strings.ContainsAny(p, "*?[") {
				for s := range existing {
					want[s] = true
				}
			}
			continue
		}
		if !strings.ContainsAny(schemaPat, "*?[\\") {
			addLiteral(schemaPat)
			continue
		}
		for s := range existing {
			if ok, _ := path.Match(schemaPat, s); ok {
				want[s] = true
			}
		}
	}
	targetSchemaOf := func(src string) string {
		if to, ok := rename[src]; ok {
			src = to
		}
		s, _, _ := strings.Cut(src, ".")
		return s
	}
	schemaOf := func(name string) string { s, _, _ := strings.Cut(name, "."); return s }
	for _, to := range rename {
		addLiteral(schemaOf(to))
	}
	added, err := readAddedTables(ctx, db, pipelineID)
	if err != nil {
		return nil, nil, err
	}
	for _, t := range added {
		addLiteral(targetSchemaOf(t))
	}
	for _, p := range exclude {
		if s, ok := strings.CutSuffix(strings.TrimSpace(p), ".*"); ok && !strings.ContainsAny(s, "*?[\\.") {
			// A source schema excluded entirely; keep it if a rename or an added table still lands there.
			keep := false
			for _, to := range rename {
				keep = keep || schemaOf(to) == s
			}
			for _, t := range added {
				keep = keep || targetSchemaOf(t) == s
			}
			if !keep {
				delete(want, s)
			}
		}
	}
	for s := range want {
		if existing[s] {
			schemas = append(schemas, s)
		} else {
			missing = append(missing, s)
		}
	}
	sort.Strings(schemas)
	sort.Strings(missing)
	return schemas, missing, nil
}

// readAddedTables: tables added at runtime to the pipeline (source names), nil when the metadata table
// does not exist.
func readAddedTables(ctx context.Context, db *sql.DB, pipelineID string) ([]string, error) {
	var exists bool
	if err := db.QueryRowContext(ctx, `SELECT to_regclass('_strand_added_table') IS NOT NULL`).Scan(&exists); err != nil {
		return nil, fmt.Errorf("look up _strand_added_table: %w", err)
	}
	if !exists {
		return nil, nil
	}
	rows, err := db.QueryContext(ctx, `SELECT table_name FROM _strand_added_table WHERE pipeline_id = $1`, pipelineID)
	if err != nil {
		return nil, fmt.Errorf("read _strand_added_table: %w", err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var t string
		if err := rows.Scan(&t); err != nil {
			return nil, err
		}
		out = append(out, t)
	}
	return out, rows.Err()
}
