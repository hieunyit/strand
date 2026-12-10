package main

import (
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"

	drivermysql "github.com/go-sql-driver/mysql"
	"github.com/spf13/cobra"

	"strand/internal/config"
	"strand/internal/exitcode"
	"strand/internal/promote"
)

var (
	rollbackTargetDSN      string
	rollbackFenceDSN       string
	rollbackPipelineID     string
	rollbackEngine         string
	rollbackAppRole        string
	rollbackSchemas        []string
	rollbackSourceAppRoles []string
	rollbackForce          bool
	rollbackTargetFromCfg  bool
	rollbackFenceFromCfg   bool
)

// strand promote rollback: undo a promote whose target took no writes (spec: promote rollback decision
// 2026-11-30). The source fence is lifted, the target is held read-only again, the pipeline continues.
func newPromoteRollbackCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "rollback",
		Short: "Undo a promote: unfence the source, hold the target read-only, keep the pipeline going",
		Long: `Undo a promote. Refused (exit 10 promote_rollback_target_written) when the target took writes since
promote opened it, or when that cannot be proven; the refused run changes nothing. --force rolls back
anyway: those target writes stay on the target only and are not copied to the source.

Stop the application's writes to the target (and point it back to the source) before rolling back.`,
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx := cmd.Context()
			if rollbackTargetDSN == "" {
				rollbackTargetDSN = os.Getenv(envPromoteTargetDSN)
			}
			if rollbackFenceDSN == "" {
				rollbackFenceDSN = os.Getenv(envPromoteFenceDSN)
			}
			var pcfg *config.Config
			if cfgPath != "" {
				c, err := config.LoadFile(cfgPath)
				if err != nil {
					return err
				}
				pcfg = c
			}
			if err := resolvePromoteEndpoints(pcfg,
				promoteEndpointSpec{"target", &rollbackTargetDSN, rollbackTargetFromCfg, envPromoteTargetUser, envPromoteTargetPassword},
				promoteEndpointSpec{"fence", &rollbackFenceDSN, rollbackFenceFromCfg, envPromoteFenceUser, envPromoteFencePassword},
			); err != nil {
				return err
			}
			if err := normalizeDSNFlags(&rollbackTargetDSN, &rollbackFenceDSN); err != nil {
				return err
			}
			if rollbackTargetDSN == "" || rollbackFenceDSN == "" {
				return exitcode.New(exitcode.ErrBinlogConfigInvalid, exitcode.InvalidSyntax,
					"rollback needs --target and --fence (the source whose fence is lifted), or --target-from-config and --fence-from-config", nil)
			}
			targetIsPG := isPGDSN(rollbackTargetDSN) || (rollbackTargetFromCfg && isPGConnKind(pcfg.Target.Kind))
			fenceIsPG := isPGDSN(rollbackFenceDSN) || (rollbackFenceFromCfg && isPGConnKind(pcfg.Source.Kind))
			targetEndpoint, fenceEndpoint := rollbackTargetDSN, rollbackFenceDSN
			if pcfg != nil {
				c := pcfg
				if !cmd.Flags().Changed("pipeline") {
					rollbackPipelineID = c.Name
				} else if rollbackPipelineID != c.Name {
					return exitcode.New(exitcode.ErrBinlogConfigInvalid, exitcode.InvalidSyntax,
						fmt.Sprintf("--pipeline %q does not match the name %q in %s", rollbackPipelineID, c.Name, cfgPath), nil)
				}
				// The saved bastions, as for promote.
				t := &config.Config{Target: c.Target}
				t.Target.DSN = targetEndpoint
				closeT, err := config.OpenSSHTunnels(ctx, t)
				if err != nil {
					return err
				}
				defer closeT()
				targetEndpoint = t.Target.DSN
				src := &config.Config{Source: c.Source}
				src.Source.DSN = fenceEndpoint
				closeS, err := config.OpenSSHTunnels(ctx, src)
				if err != nil {
					return err
				}
				defer closeS()
				fenceEndpoint = src.Source.DSN
			}
			if rollbackPipelineID == "" {
				rollbackPipelineID = "default"
			}

			engine := strings.ToLower(strings.TrimSpace(rollbackEngine))
			isPG := engine == "pg" || engine == "postgres" || engine == "postgresql" || (engine == "auto" && targetIsPG)
			logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))

			var tgt promote.TargetDriver
			var store promote.StateStore
			if isPG {
				db, err := config.OpenSQL("pgx", targetEndpoint)
				if err != nil {
					return fmt.Errorf("connect target DB (PG): %w", err)
				}
				defer db.Close()
				if !cmd.Flags().Changed("schemas") {
					s, err := pipelineSchemas(ctx, db, pcfg, rollbackPipelineID, cmd.ErrOrStderr())
					if err != nil {
						return err
					}
					rollbackSchemas = s
				}
				tgt = promote.NewPGTargetDriver(db, rollbackAppRole).WithSchemas(rollbackSchemas...).WithPipeline(rollbackPipelineID)
				store = promote.NewPGStateStore(db)
			} else {
				dsn := targetEndpoint
				if c, err := drivermysql.ParseDSN(targetEndpoint); err == nil {
					c.ParseTime = true
					dsn = c.FormatDSN()
				}
				db, err := sql.Open("mysql", dsn)
				if err != nil {
					return fmt.Errorf("connect target DB: %w", err)
				}
				defer db.Close()
				tgt = promote.NewMySQLTargetDriver(db).WithPipeline(rollbackPipelineID)
				store = promote.NewDBStateStore(db)
			}

			var src promote.SourceDriver
			if fenceIsPG {
				db, err := config.OpenSQL("pgx", fenceEndpoint)
				if err != nil {
					return exitcode.New(exitcode.ErrBinlogConfigInvalid, exitcode.InvalidSyntax, fmt.Sprintf("invalid --fence DSN: %v", err), err)
				}
				defer db.Close()
				src = promote.NewPGSourceDriver(db, rollbackSourceAppRoles...)
			} else {
				db, err := sql.Open("mysql", fenceEndpoint)
				if err != nil {
					return exitcode.New(exitcode.ErrBinlogConfigInvalid, exitcode.InvalidSyntax, fmt.Sprintf("invalid --fence DSN: %v", err), err)
				}
				defer db.Close()
				src = promote.NewMySQLSourceDriver(db).WithLogger(logger)
			}

			res, err := promote.Rollback(ctx, promote.RollbackConfig{PipelineID: rollbackPipelineID, Force: rollbackForce}, store, src, tgt, logger)
			report := promote.RollbackReport{OK: err == nil, Result: res}
			if err != nil {
				report.Message = err.Error()
				var xe *exitcode.Error
				if errors.As(err, &xe) {
					report.Code, report.Message = xe.Code, xe.Message
				}
				if len(res.Writes.Tables) > 0 {
					fmt.Println("Target writes since promote opened it:")
					for _, w := range res.Writes.Tables {
						fmt.Printf("  - %s: %d row(s)\n", w.Table, w.Rows)
					}
				}
				fmt.Println(report.Line())
				return err
			}
			loginsUnknown := res.SourceLogins != nil && res.SourceLogins.Unknown
			switch {
			case loginsUnknown:
				fmt.Printf("Promote of %s rolled back: the source is read-write again and the target is read-only, but application roles the fence set NOLOGIN may still be unable to log in "+
					"(no record of them: promote by an older Strand). Re-run with --source-app-roles <roles> to give them LOGIN again.\n", rollbackPipelineID)
			case res.AlreadyRolledBack:
				fmt.Printf("Promote of %s was already rolled back; the source fence was lifted again.\n", rollbackPipelineID)
			case !res.TargetWasOpen:
				fmt.Printf("Promote of %s had not opened the target: the source fence is lifted, the target stays read-only.\n", rollbackPipelineID)
			default:
				fmt.Printf("Promote of %s rolled back: the source accepts writes again, the target is read-only.\n", rollbackPipelineID)
			}
			if l := res.SourceLogins; l != nil {
				if len(l.Restored) > 0 {
					fmt.Printf("  source roles given LOGIN again: %s\n", strings.Join(l.Restored, ", "))
				}
				if len(l.KeptNoLogin) > 0 {
					fmt.Printf("  source roles left NOLOGIN (they were NOLOGIN before promote): %s\n", strings.Join(l.KeptNoLogin, ", "))
				}
			}
			if res.Forced {
				fmt.Printf("Forced: these target writes stay on the target only: %s\n", res.Writes.Summary())
				fmt.Println("Run `strand verify` once the pipeline has caught up, and `strand repair` for the rows that differ.")
			}
			for _, t := range res.UndoneTriggers {
				fmt.Printf("  dropped trigger %s on the target\n", t)
			}
			for _, e := range res.DisabledEvents {
				fmt.Printf("  disabled event %s on the target\n", e)
			}
			fmt.Println("Point the application back to the source, and keep (or start) `strand sync` for this pipeline.")
			fmt.Println(report.Line())
			return nil
		},
	}
	cmd.Flags().StringVar(&rollbackTargetDSN, "target", "", "DSN of the target, a promote account (or env "+envPromoteTargetDSN+")")
	cmd.Flags().StringVar(&rollbackFenceDSN, "fence", "", "DSN of the source whose fence is lifted (or env "+envPromoteFenceDSN+")")
	cmd.Flags().BoolVar(&rollbackTargetFromCfg, "target-from-config", false, "Use the target connection of the config (-c); the account comes from "+envPromoteTargetUser+"/"+envPromoteTargetPassword+" when set")
	cmd.Flags().BoolVar(&rollbackFenceFromCfg, "fence-from-config", false, "Use the source connection of the config (-c); the account comes from "+envPromoteFenceUser+"/"+envPromoteFencePassword+" when set")
	cmd.Flags().StringVar(&rollbackPipelineID, "pipeline", "default", "pipeline name (default: name in -c)")
	cmd.Flags().StringVar(&rollbackEngine, "engine", "auto", "target engine: mysql | pg | auto (from the DSN)")
	cmd.Flags().StringVar(&rollbackAppRole, "app-role", "app_rw", "PostgreSQL target: application role held read-only again")
	cmd.Flags().StringSliceVar(&rollbackSchemas, "schemas", []string{"public"}, "PostgreSQL target: schemas of the application tables (default with -c: the pipeline's target schemas from tables.include/rename; without -c: public)")
	cmd.Flags().StringSliceVar(&rollbackSourceAppRoles, "source-app-roles", nil, "PostgreSQL source: roles to give LOGIN again besides those recorded by promote's fence (roles NOLOGIN before promote stay NOLOGIN)")
	cmd.Flags().BoolVar(&rollbackForce, "force", false, "roll back even when the target took writes since promote (they stay on the target only)")
	return cmd
}
