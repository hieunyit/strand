package config

import (
	"fmt"
	"net/url"
	"strings"

	drivermysql "github.com/go-sql-driver/mysql"
)

// WithCredentials returns a resolved SQL connection string (the DSN of a loaded config: go-sql-driver form for
// MySQL, URL or keyword/value form for PostgreSQL) with another account. It keeps host, port, database, TLS
// and the other parameters, so a privileged command (promote) reaches the same server as the pipeline.
//
// user == "" keeps the account of dsn and replaces only its password when password != "". user != "" sets
// both: an empty password then means no password (PostgreSQL falls back to its passfile).
func WithCredentials(kind, dsn, user, password string) (string, error) {
	if user == "" && password == "" {
		return dsn, nil
	}
	switch strings.ToLower(strings.TrimSpace(kind)) {
	case "mysql":
		c, err := drivermysql.ParseDSN(dsn)
		if err != nil {
			return "", fmt.Errorf("parse MySQL connection: %v", err)
		}
		if user != "" {
			c.User = user
		}
		c.Passwd = password
		return c.FormatDSN(), nil
	case "postgres", "postgresql", "pg":
		l := strings.ToLower(strings.TrimSpace(dsn))
		if strings.HasPrefix(l, "postgres://") || strings.HasPrefix(l, "postgresql://") {
			u, err := url.Parse(strings.TrimSpace(dsn))
			if err != nil {
				return "", fmt.Errorf("parse PostgreSQL URL: %v", err)
			}
			name := user
			if name == "" && u.User != nil {
				name = u.User.Username()
			}
			if password != "" {
				u.User = url.UserPassword(name, password)
			} else {
				u.User = url.User(name)
			}
			// user/password given as query parameters would override the userinfo.
			q := u.Query()
			if q.Has("user") || q.Has("password") {
				q.Del("user")
				q.Del("password")
				u.RawQuery = q.Encode()
			}
			return u.String(), nil
		}
		// keyword/value form: a later keyword overrides an earlier one (libpq and pgx).
		var b strings.Builder
		b.WriteString(strings.TrimSpace(dsn))
		if user != "" {
			b.WriteString(" user=" + pgQuoteValue(user))
		}
		b.WriteString(" password=" + pgQuoteValue(password))
		return b.String(), nil
	default:
		return "", fmt.Errorf("connection kind %q has no SQL account to replace", kind)
	}
}

// pgQuoteValue quotes a keyword/value connection value: 'v' with \ and ' escaped.
func pgQuoteValue(v string) string {
	return "'" + strings.NewReplacer(`\`, `\\`, `'`, `\'`).Replace(v) + "'"
}

// Endpoint describes where a connection leads, without its password: "user@host:port/db" (MySQL driver DSN,
// PostgreSQL URL or keyword form, or split MySQL fields). Unparseable input gives "".
func Endpoint(kind, dsn, host string, port int, user, database string) string {
	if dsn == "" && host != "" {
		if port == 0 {
			port = 3306
			if strings.HasPrefix(strings.ToLower(kind), "postgres") {
				port = 5432
			}
		}
		return fmt.Sprintf("%s@%s:%d/%s", user, host, port, database)
	}
	switch strings.ToLower(strings.TrimSpace(kind)) {
	case "mysql":
		d := dsn
		if strings.HasPrefix(strings.ToLower(d), "mysql://") {
			if n, err := mysqlURLToDSN(d); err == nil {
				d = n
			}
		}
		c, err := drivermysql.ParseDSN(d)
		if err != nil {
			return ""
		}
		return c.User + "@" + c.Addr + "/" + c.DBName
	case "postgres", "postgresql", "pg":
		c, err := ParsePGConnConfig(dsn)
		if err != nil {
			return ""
		}
		return fmt.Sprintf("%s@%s:%d/%s", c.User, c.Host, c.Port, c.Database)
	}
	return ""
}
