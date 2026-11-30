package main

import (
	"fmt"
	"os"
	"strings"

	"strand/internal/config"
	"strand/internal/exitcode"
)

// Promote and rollback need an account with more privileges than the pipeline's (fence, read_only, ALTER
// ROLE...). --target-from-config / --fence-from-config reuse the pipeline's own connection (host, port,
// database, TLS, SSH tunnel) and take only the account from the environment, so the operator does not type
// a whole DSN again and cannot point promote at another server by mistake.
const (
	envPromoteTargetUser     = "STRAND_PROMOTE_TARGET_USER"
	envPromoteTargetPassword = "STRAND_PROMOTE_TARGET_PASSWORD"
	envPromoteFenceUser      = "STRAND_PROMOTE_FENCE_USER"
	envPromoteFencePassword  = "STRAND_PROMOTE_FENCE_PASSWORD"
)

func isPGConnKind(kind string) bool {
	switch strings.ToLower(strings.TrimSpace(kind)) {
	case "postgres", "postgresql", "pg":
		return true
	}
	return false
}

// promoteEndpointSpec is one side (target or fence) of promote / promote rollback.
type promoteEndpointSpec struct {
	flag       string  // "target" | "fence"
	dsn        *string // --target / --fence (or its env)
	fromConfig bool    // --target-from-config / --fence-from-config
	userEnv    string
	passEnv    string
}

// resolvePromoteEndpoints fills the DSN of every side that asks for the pipeline's connection. c is the
// loaded pipeline config (nil without -c). It refuses a side that mixes a DSN with --*-from-config, and an
// account in the environment that no side uses (it would be silently ignored).
func resolvePromoteEndpoints(c *config.Config, sides ...promoteEndpointSpec) error {
	bad := func(msg string) error {
		return exitcode.New(exitcode.ErrBinlogConfigInvalid, exitcode.InvalidSyntax, msg, nil)
	}
	for _, s := range sides {
		user, pass := os.Getenv(s.userEnv), os.Getenv(s.passEnv)
		if !s.fromConfig {
			if user != "" || pass != "" {
				return bad(fmt.Sprintf("%s/%s are set but --%s-from-config is not: they only apply to the pipeline's own connection", s.userEnv, s.passEnv, s.flag))
			}
			continue
		}
		if *s.dsn != "" {
			return bad(fmt.Sprintf("--%s (or its environment variable) and --%s-from-config are exclusive", s.flag, s.flag))
		}
		if c == nil {
			return bad(fmt.Sprintf("--%s-from-config needs the pipeline config (-c)", s.flag))
		}
		kind, dsn, side := c.Target.Kind, c.Target.DSN, "target"
		if s.flag == "fence" {
			kind, dsn, side = c.Source.Kind, c.Source.DSN, "source"
		}
		if config.IsMongoKind(kind) {
			return bad(fmt.Sprintf("--%s-from-config: %s.kind %s has no promote", s.flag, side, kind))
		}
		if dsn == "" {
			return bad(fmt.Sprintf("--%s-from-config: %s has no connection in %s", s.flag, side, cfgPath))
		}
		out, err := config.WithCredentials(kind, dsn, user, pass)
		if err != nil {
			return bad(fmt.Sprintf("--%s-from-config: %v", s.flag, err))
		}
		*s.dsn = out
	}
	return nil
}
