package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/spf13/cobra"
	"log/slog"

	"strand/internal/backup"
	"strand/internal/mcp"
	"strand/internal/mcpsvc"
	"strand/internal/web"
	"strand/internal/web/store"
)

// newMcpCmd exposes the durable backup catalog over MCP stdio. stdout is reserved
// for JSON-RPC; diagnostics and startup failures use stderr through Cobra/main.
func newMcpCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "mcp",
		Short: "Expose the backup catalog and the pipelines' state over MCP stdio (read-only)",
		Long: "Run a read-only MCP server over stdin/stdout using the Web metadata database: the backup catalog, and the registered " +
			"pipelines with their live state read from each pipeline's admin socket. Configure it with --config web.yaml or STRAND_WEB_DATABASE_DSN.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx, stop := signal.NotifyContext(cmd.Context(), syscall.SIGTERM, os.Interrupt)
			defer stop()

			logger := slog.New(slog.NewTextHandler(cmd.ErrOrStderr(), &slog.HandlerOptions{Level: slog.LevelWarn}))
			st, err := web.CLIStore(ctx, cfgPath, logger)
			if err != nil {
				return fmt.Errorf("open backup metadata store: %w", err)
			}
			if st == nil {
				return fmt.Errorf("backup metadata database is required; provide --config web.yaml with database.dsn or set STRAND_WEB_DATABASE_DSN")
			}
			defer st.Close()

			catalog, err := backup.NewCatalog(st)
			if err != nil {
				return fmt.Errorf("initialize backup catalog: %w", err)
			}
			service := mcpsvc.Catalog{Catalog: catalog}
			auditor := mcpAuditor{st: st}
			if err := mcp.Serve(ctx, cmd.InOrStdin(), cmd.OutOrStdout(), service, mcp.WithAuditor(auditor),
				mcp.WithPipelines(newPipelineMCPService(st))); err != nil && ctx.Err() == nil {
				return fmt.Errorf("MCP stdio server: %w", err)
			}
			return nil
		},
	}
}

// mcpAuditor writes one Web audit row per MCP tool call (action "mcp.<tool>"), so MCP access shows up
// in the same audit trail as the Web UI and the backup CLI.
type mcpAuditor struct{ st store.Store }

func (a mcpAuditor) Audit(ctx context.Context, tool string, args map[string]any, result string) error {
	known, other := mcpsvc.AuditArgs(args)
	detail := map[string]any{"arguments": known, "transport": "stdio"}
	if other > 0 {
		detail["unrecognised_arguments"] = other
	}
	return auditBackup(ctx, a.st, "mcp."+tool, result, detail)
}
