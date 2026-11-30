package backup

import (
	"context"
	"database/sql"
	"sort"
	"strings"
)

// "All databases" of a MySQL/MariaDB backup job means the application databases: the server's own schemas,
// cluster and tool metadata and Strand's own databases are left out. They are not listed after a connection
// test either. A job that names databases explicitly backs up exactly those.
var excludedMySQLDatabases = map[string]bool{
	// server schemas
	"information_schema": true, "performance_schema": true, "mysql": true, "sys": true, "ndbinfo": true,
	// InnoDB Cluster / ClusterSet metadata (MySQL Shell)
	"mysql_innodb_cluster_metadata": true,
	// default database created by managed database services
	"db_default": true,
	// Strand's metadata database (checkpoints, promote state)
	"strand": true,
}

// excludedPGDatabases: the PostgreSQL databases left out of the list after a connection test (templates
// are not listed at all). PostgreSQL "all databases" is a physical base backup of the whole cluster.
var excludedPGDatabases = map[string]bool{"db_default": true, "strand": true}

// ExcludedMySQLDatabase reports whether a MySQL/MariaDB database is left out of "all databases" by name.
func ExcludedMySQLDatabase(name string) bool { return excludedMySQLDatabases[strings.ToLower(name)] }

// ExcludedPGDatabase reports whether a PostgreSQL database is left out of the database list.
func ExcludedPGDatabase(name string) bool { return excludedPGDatabases[strings.ToLower(name)] }

// strandOnlySchemasQuery finds the schemas whose every table is a Strand metadata table (_strand_*), such
// as a pipeline target's metadata database under another name than "strand".
const strandOnlySchemasQuery = `SELECT TABLE_SCHEMA FROM information_schema.TABLES
GROUP BY TABLE_SCHEMA HAVING SUM(TABLE_NAME NOT LIKE '\_strand\_%') = 0`

// SplitMySQLDatabases lists the databases of a MySQL/MariaDB server and splits them into the application
// databases ("all databases" of a backup job) and the ones left out, both sorted.
func SplitMySQLDatabases(ctx context.Context, db *sql.DB) (apps, excluded []string, err error) {
	strandOnly := map[string]bool{}
	rows, err := db.QueryContext(ctx, strandOnlySchemasQuery)
	if err != nil {
		return nil, nil, err
	}
	for rows.Next() {
		var s string
		if rows.Scan(&s) == nil {
			strandOnly[strings.ToLower(s)] = true
		}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, nil, err
	}
	rows, err = db.QueryContext(ctx, "SHOW DATABASES")
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var d string
		if err := rows.Scan(&d); err != nil {
			return nil, nil, err
		}
		if ExcludedMySQLDatabase(d) || strandOnly[strings.ToLower(d)] {
			excluded = append(excluded, d)
		} else {
			apps = append(apps, d)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, nil, err
	}
	sort.Strings(apps)
	sort.Strings(excluded)
	return apps, excluded, nil
}
