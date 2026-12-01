package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/spf13/cobra"

	"strand/internal/backup"
	"strand/internal/backup/runner"
	"strand/internal/backup/sshtun"
	"strand/internal/exitcode"
	"strand/internal/objectstore"
	"strand/internal/web/store"
)

// backupRunnerEnv wires the managed-backup runner to the metadata store (catalog, repositories, audit)
// and the process environment (S3 credentials, encryption keys, native tools).
func backupRunnerEnv(st store.Store, out io.Writer) (*runner.Env, error) {
	cat, err := backup.NewCatalog(st)
	if err != nil {
		return nil, err
	}
	keys, err := backup.LoadKeyring(os.Getenv)
	if err != nil {
		return nil, backupUsageErr("backup encryption keys: " + err.Error())
	}
	return &runner.Env{
		Getenv: os.Getenv, Catalog: cat, Keys: keys, Log: out,
		Repo: st.GetBackupRepo, TryLock: st.TryLocked,
		Audit: func(ctx context.Context, action, result string, detail map[string]any) error {
			if e, ok := detail["error"].(string); ok {
				detail["error"] = store.Redact(e)
			}
			return auditBackup(ctx, st, action, result, detail)
		},
		NoReadBack: os.Getenv("STRAND_BACKUP_VERIFY_READBACK") == "false" || os.Getenv("STRAND_BACKUP_VERIFY_READBACK") == "0",
	}, nil
}

func printJSON(w io.Writer, v any) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}

func openManagedBackupTunnel(ctx context.Context, st store.Store, c backup.Connection) (string, int, func(), error) {
	if c.SSHTunnel == nil || c.SSHTunnel.Profile == "" {
		return sshtun.OpenForConnection(ctx, c)
	}
	box, err := store.NewBox(os.Getenv("STRAND_WEB_SECRET_KEY"))
	if err != nil {
		return "", 0, nil, err
	}
	return sshtun.OpenForStoredConnection(ctx, c, st, box)
}

// runManagedBuiltinJob runs one built-in-method backup for a managed job (tracked run, execution lock),
// then applies retention and replication.
func runManagedBuiltinJob(ctx context.Context, cmd *cobra.Command, st store.Store, job backup.Job, scheduled bool) error {
	if backup.IsUnsupportedMethod(job.Method) {
		return fmt.Errorf("backup job %s: method %q is unsupported (removed: runs on the database host)", job.ID, job.Method)
	}
	env, err := backupRunnerEnv(st, cmd.OutOrStdout())
	if err != nil {
		return err
	}
	return st.Locked(ctx, "backup-job-execution:"+job.ID, func(lockCtx context.Context) error {
		current, found, err := st.GetBackupJob(lockCtx, job.ID)
		if err != nil {
			return err
		}
		if !found || !current.UpdatedAt.Equal(job.UpdatedAt) {
			return errors.New("backup job is missing or its configuration changed")
		}
		if scheduled && !sameBackupDue(current.NextRunAt, job.NextRunAt) {
			return errBackupDueChanged
		}
		if current, err = resolveJobConnection(lockCtx, st, current, os.Getenv); err != nil {
			return err
		}
		_, err = runTrackedBackupJob(lockCtx, st, current, func(runCtx context.Context) error {
			runLog := backup.RunLogFrom(runCtx)
			if runLog != nil {
				env.Log = io.MultiWriter(cmd.OutOrStdout(), runLog)
				logBackupJobPlan(runLog, current)
			}
			if current.ConnectionID != "" {
				c, ok, err := st.GetBackupConnection(runCtx, current.ConnectionID)
				if err != nil {
					return err
				}
				if ok && c.SSHTunnel != nil {
					runLog.Printf("opening SSH tunnel through %s to %s:%d", c.SSHTunnel.Host, current.Conn.Host, current.Conn.Port)
					addrHost, addrPort, closeTunnel, err := openManagedBackupTunnel(runCtx, st, c)
					if err != nil {
						return fmt.Errorf("open ssh tunnel: %w", err)
					}
					defer closeTunnel()
					runLog.Printf("SSH tunnel open: the database is reached at %s:%d", addrHost, addrPort)
					current.Conn.TLSServerName, current.Conn.Host, current.Conn.Port = current.Conn.Host, addrHost, addrPort
				}
			}
			rec, err := env.RunJob(runCtx, current)
			if err != nil {
				return err
			}
			backup.SetRunReport(runCtx, &backup.RunReport{
				BackupID:     rec.ID,
				BytesRead:    rec.PlainBytes,
				BytesWritten: rec.Bytes,
			})
			// A failed copy does not fail the run: the backup exists, and retrying the run would take another
			// full backup. The run is partial; the next run copies what is still missing.
			var copyErr error
			if current.ReplicateTo != "" {
				runLog.Printf("copying backup %s to repository %s", rec.ID, current.ReplicateTo)
				if cp, err := env.Copy(runCtx, rec, current.ReplicateTo); err != nil {
					copyErr = fmt.Errorf("backup %s completed but replication to %s failed: %w", rec.ID, current.ReplicateTo, err)
					runLog.Printf("copy failed: %v", err)
				} else {
					runLog.Printf("copy %s stored in repository %s", cp.ID, current.ReplicateTo)
					copyErr = copyMissingReplicas(runCtx, st, env, current, rec.ID)
				}
			}
			if runCtx.Err() != nil {
				return errors.Join(copyErr, runCtx.Err())
			}
			if current.Retention.Enabled() {
				runLog.Printf("applying retention (%s)", retentionSummary(current.Retention))
				res, err := env.PruneJob(runCtx, current, false)
				if err != nil {
					fmt.Fprintf(cmd.ErrOrStderr(), "retention: %v\n", err)
					runLog.Printf("retention failed: %v", err)
				} else {
					if len(res.Expired) > 0 || len(res.Errors) > 0 {
						fmt.Fprintf(cmd.OutOrStdout(), "retention: expired %d backup(s), %d error(s)\n", len(res.Expired), len(res.Errors))
					}
					runLog.Printf("retention: %d backup(s) expired, %d error(s)", len(res.Expired), len(res.Errors))
					for _, id := range res.Expired {
						runLog.Printf("retention: expired %s", id)
					}
					for _, id := range res.Skipped {
						runLog.Printf("retention: %s kept for now (in use by a restore or verification)", id)
					}
					for _, e := range res.Errors {
						runLog.Printf("retention error: %v", e)
					}
				}
			}
			return backup.Partial(copyErr)
		})
		// cron/daily/weekly/monthly jobs: the store only knows every_seconds, so move the due time to the
		// schedule's next occurrence (also after Run now).
		if aerr := advanceSchedule(context.WithoutCancel(lockCtx), st, current.ID, time.Now()); aerr != nil && err == nil {
			err = aerr
		}
		return err
	})
}

// copyMissingReplicas copies to the job's replication repository the backups of its recent partial runs
// that still have no copy there (their copy failed). It returns the copies that failed again.
func copyMissingReplicas(ctx context.Context, st store.Store, env *runner.Env, job backup.Job, current string) error {
	runs, err := st.ListBackupRuns(ctx, store.BackupRunFilter{JobID: job.ID, Status: backup.RunStatusPartial, Limit: 10})
	if err != nil {
		return fmt.Errorf("list partial runs: %w", err)
	}
	runLog := backup.RunLogFrom(ctx)
	var errs []error
	seen := map[string]bool{current: true}
	for _, r := range runs {
		if r.BackupID == "" || seen[r.BackupID] {
			continue
		}
		seen[r.BackupID] = true
		rec, ok, err := env.Catalog.Get(ctx, r.BackupID)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		if !ok || rec.Status != backup.StatusComplete || rec.CopyOf != "" {
			continue // expired or deleted since
		}
		copied, err := hasReplica(ctx, env, rec, job.ReplicateTo)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		if copied {
			continue
		}
		runLog.Printf("copying backup %s (from partial run %s) to repository %s", rec.ID, r.ID, job.ReplicateTo)
		cp, err := env.Copy(ctx, rec, job.ReplicateTo)
		if err != nil {
			runLog.Printf("copy of %s failed again: %v", rec.ID, err)
			errs = append(errs, fmt.Errorf("replication of earlier backup %s to %s failed: %w", rec.ID, job.ReplicateTo, err))
			continue
		}
		runLog.Printf("copy %s stored in repository %s", cp.ID, job.ReplicateTo)
	}
	return errors.Join(errs...)
}

// hasReplica reports whether rec has a complete copy in repository repo.
func hasReplica(ctx context.Context, env *runner.Env, rec backup.Record, repo string) (bool, error) {
	after := rec.CreatedAt.Add(-time.Second)
	rs, err := env.Catalog.ListAll(ctx, backup.Filter{JobID: rec.JobID, Repository: repo, Status: backup.StatusComplete, CreatedAfter: &after}, 0)
	if err != nil {
		return false, err
	}
	for _, r := range rs {
		if r.CopyOf == rec.ID {
			return true, nil
		}
	}
	return false, nil
}

// logBackupJobPlan writes what a run is about to do: method, server, scope, repository and encoding.
func logBackupJobPlan(l *backup.RunLog, j backup.Job) {
	scope := "all databases"
	if len(j.Conn.Databases) > 0 {
		scope = "databases " + strings.Join(j.Conn.Databases, ", ")
	}
	if j.Method == backup.MethodPGBaseBackup {
		scope = "whole cluster"
	}
	server := fmt.Sprintf("%s:%d", j.Conn.Host, j.Conn.Port)
	if j.Conn.URIEnv != "" {
		server = "URI from " + j.Conn.URIEnv
	}
	l.Printf("job %s: %s backup of %s (%s) as %s, %s", j.ID, j.Method, j.Source, server, orDash(j.Conn.User), scope)
	tls := j.Conn.TLSMode
	if tls == "" {
		tls = "default"
	}
	comp := "off"
	if j.Compress {
		comp = backup.CompressionName(j.Compression)
		if j.CompressLevel > 0 {
			comp += fmt.Sprintf(" level %d", j.CompressLevel)
		}
	}
	enc := "off"
	if j.Encrypt {
		enc = "on (AES-256-GCM)"
	}
	bw := "unlimited"
	if j.BandwidthKBps > 0 {
		bw = fmt.Sprintf("%d KB/s", j.BandwidthKBps)
	}
	l.Printf("repository %s, TLS %s, compression %s, encryption %s, upload bandwidth %s", orDash(j.Repository), tls, comp, enc, bw)
}

func orDash(s string) string {
	if s == "" {
		return "-"
	}
	return s
}

// retentionSummary is a short description of a retention policy ("keep last 5, daily 7").
func retentionSummary(r backup.RetentionPolicy) string {
	var parts []string
	add := func(n int, what string) {
		if n > 0 {
			parts = append(parts, fmt.Sprintf("%s %d", what, n))
		}
	}
	add(r.KeepLast, "keep last")
	add(r.KeepHourly, "hourly")
	add(r.KeepDaily, "daily")
	add(r.KeepWeekly, "weekly")
	add(r.KeepMonthly, "monthly")
	add(r.KeepYearly, "yearly")
	add(r.KeepWithinDays, "everything within days")
	add(r.MaxAgeDays, "max age days")
	if len(parts) == 0 {
		return "keep everything"
	}
	return strings.Join(parts, ", ")
}

// runManagedBuiltinSchedule is the scheduler loop of a built-in-method job: it runs while the job keeps
// the revision it started with (an edit restarts the scheduler from the Web).
func runManagedBuiltinSchedule(ctx context.Context, cmd *cobra.Command, st store.Store, jobID string, once bool) error {
	job, found, err := st.GetBackupJob(ctx, jobID)
	if err != nil {
		return err
	}
	if !found || job.IsCustom() {
		return errors.New("backup job is missing or uses a custom wrapper (pass the wrapper command)")
	}
	if backup.IsUnsupportedMethod(job.Method) {
		return fmt.Errorf("backup job %s: method %q is unsupported (removed: runs on the database host)", jobID, job.Method)
	}
	// Preflight: without its native tool every run would fail; refuse before a run, a catalog record or a
	// restore point is created.
	if err := runner.CheckTools(os.Getenv, runner.BackupToolNeeds(job.Method)); err != nil {
		return fmt.Errorf("backup job %s: %w", jobID, err)
	}
	if once {
		return runManagedBuiltinJob(ctx, cmd, st, job, false)
	}
	return runScheduleLoop(ctx, cmd.ErrOrStderr(), cmd.OutOrStdout(), st, jobID, schedulerOptions{
		limits: concurrencyFromEnv(os.Getenv),
		run: func(c context.Context, j backup.Job) error {
			return runManagedBuiltinJob(c, cmd, st, j, true)
		},
	})
}

func openBackupStoreOnly(ctx context.Context) (store.Store, error) {
	st, _, err := openBackupCatalog(ctx)
	return st, err
}

func newBackupPruneCmd() *cobra.Command {
	var jobID, repoID string
	var dryRun, asJSON bool
	cmd := &cobra.Command{
		Use:   "prune",
		Short: "Apply retention policies: delete expired backups from S3 and mark them expired",
		Long: `Apply the retention policy of a managed job (--job-id) or the default policy of a repository
(--repository, for backups that belong to no job). --dry-run shows the decision for every backup
without deleting anything. Legal hold and S3 Object Lock retention always win.`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			if (jobID == "") == (repoID == "") {
				return backupUsageErr("exactly one of --job-id and --repository is required")
			}
			ctx, stop := signal.NotifyContext(cmd.Context(), syscall.SIGTERM, os.Interrupt)
			defer stop()
			st, err := openBackupStoreOnly(ctx)
			if err != nil {
				return err
			}
			defer st.Close()
			env, err := backupRunnerEnv(st, cmd.ErrOrStderr())
			if err != nil {
				return err
			}
			var results []runner.PruneResult
			if jobID != "" {
				job, ok, err := st.GetBackupJob(ctx, jobID)
				if err != nil || !ok {
					return backupUsageErr("backup job not found")
				}
				r, err := env.PruneJob(ctx, job, dryRun)
				if err != nil {
					return err
				}
				results = append(results, r)
			} else {
				repo, ok, err := st.GetBackupRepo(ctx, repoID)
				if err != nil || !ok {
					return backupUsageErr("backup repository not found")
				}
				if results, err = env.PruneRepository(ctx, repo, dryRun); err != nil {
					return err
				}
			}
			if asJSON {
				return printJSON(cmd.OutOrStdout(), results)
			}
			failures := 0
			for _, r := range results {
				for _, d := range r.Decisions {
					verdict := "keep  "
					if !d.Keep {
						verdict = "expire"
					}
					fmt.Fprintf(cmd.OutOrStdout(), "%s %-40s %-11s %s  %v\n", verdict, d.ID, d.Kind, d.Created, d.Reasons)
				}
				for _, e := range r.Errors {
					fmt.Fprintf(cmd.ErrOrStderr(), "error: %s\n", e)
				}
				failures += len(r.Errors)
			}
			if failures > 0 {
				return fmt.Errorf("%d backup(s) could not be expired", failures)
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&jobID, "job-id", "", "managed backup job")
	cmd.Flags().StringVar(&repoID, "repository", "", "repository (backups without a job)")
	cmd.Flags().BoolVar(&dryRun, "dry-run", false, "only show what would be expired")
	cmd.Flags().BoolVar(&asJSON, "json", false, "print JSON")
	return cmd
}

// pushEncodingFlags are the --compress/--compression/--encrypt flags of push and schedule.
type pushEncodingFlags struct {
	compress, encrypt bool
	level             int
	compression       string
}

// pushEncoding holds the flags (one command per process).
var pushEncoding pushEncodingFlags

// options are the encoding options of the flags. The key is a placeholder: Format and Compression only
// depend on whether one is used.
func (p pushEncodingFlags) options() backup.EncodeOptions {
	o := backup.EncodeOptions{Compress: p.compress, Algorithm: p.compression, Level: p.level}
	if p.encrypt {
		o.Key = &backup.Key{}
	}
	return o
}

func addPushEncodingFlags(cmd *cobra.Command) {
	cmd.Flags().BoolVar(&pushEncoding.compress, "compress", false, "compress the payload before upload (algorithm: --compression)")
	cmd.Flags().StringVar(&pushEncoding.compression, "compression", backup.CompressionZstd, "compression algorithm with --compress: zstd or gzip (an unencrypted gzip payload is a standard .gz file)")
	cmd.Flags().IntVar(&pushEncoding.level, "compress-level", 0, "compression level 1 (fastest) - 4 (best); 0 = default")
	cmd.Flags().BoolVar(&pushEncoding.encrypt, "encrypt", false, "encrypt the payload (AES-256-GCM) with the active key of STRAND_BACKUP_ENCRYPTION_KEYS")
}

// uploadPushPayload uploads an artifact stream, compressed/encrypted when requested; meta is nil for raw.
func uploadPushPayload(ctx context.Context, obj interface {
	Upload(context.Context, string, io.Reader, int64, string) (objectstore.ObjectInfo, error)
}, key string, src io.Reader, size int64) (objectstore.ObjectInfo, *backup.Meta, error) {
	if !pushEncoding.compress && !pushEncoding.encrypt {
		info, err := obj.Upload(ctx, key, src, size, "")
		return info, nil, err
	}
	opt := backup.EncodeOptions{Compress: pushEncoding.compress, Algorithm: pushEncoding.compression, Level: pushEncoding.level}
	if pushEncoding.encrypt {
		keys, err := backup.LoadKeyring(os.Getenv)
		if err != nil {
			return objectstore.ObjectInfo{}, nil, err
		}
		if keys == nil {
			return objectstore.ObjectInfo{}, nil, errors.New("--encrypt needs STRAND_BACKUP_ENCRYPTION_KEYS (or _KEY)")
		}
		k := *keys.Active
		opt.Key = &k
	}
	info, st, err := backup.EncodeUpload(src, opt, func(body io.Reader) (objectstore.ObjectInfo, error) {
		return obj.Upload(ctx, key, body, -1, "")
	})
	if err != nil {
		return info, nil, err
	}
	m := backup.Meta{Format: opt.Format(), Compression: opt.Compression(), PlainBytes: st.PlainBytes, PlainSHA256: st.PlainSHA256}
	if opt.Key != nil {
		m.KeyID = opt.Key.ID
	}
	return info, &m, nil
}

func addBackupProCommands(cmd *cobra.Command) {
	cmd.AddCommand(newBackupPruneCmd(), newBackupKeygenCmd(), newBackupCopyCmd(), newBackupVerifyCmd(),
		newBackupRestoreCmd(), newBackupLogArchiveCmd(), newBackupDeleteCmd())
}

// backupRejected is the exit-3 error of an operation refused because of the record's state.
func backupRejected(err error) error {
	return exitcode.New("backup_rejected", exitcode.Rejected, err.Error(), err)
}

func newBackupDeleteCmd() *cobra.Command {
	var id string
	var abandoned, asJSON bool
	cmd := &cobra.Command{
		Use:   "delete",
		Short: "Delete a restore point that is not complete (failed, expired) and the objects it uploaded",
		Long: `Delete a failed or expired restore point: its partial objects in the repository (payload, an
unfinished multipart upload, the manifest) and then its catalog record. Complete restore points are never
deleted by hand: the retention policy (strand backup prune) removes them. Legal hold and S3 Object Lock
retention refuse the delete. A record still queued/uploading/verifying is refused unless --abandoned says its
backup process is gone (the Web checks that before it passes the flag); it is marked failed first.`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			if !backup.ValidID(id) {
				return backupUsageErr("--id is required")
			}
			ctx, stop := signal.NotifyContext(cmd.Context(), syscall.SIGTERM, os.Interrupt)
			defer stop()
			st, err := openBackupStoreOnly(ctx)
			if err != nil {
				return err
			}
			defer st.Close()
			env, err := backupRunnerEnv(st, cmd.ErrOrStderr())
			if err != nil {
				return err
			}
			rec, ok, err := env.Catalog.Get(ctx, id)
			if err != nil || !ok {
				return backupUsageErr("backup not found")
			}
			if backup.InProgress(rec.Status) {
				if !abandoned {
					return backupRejected(fmt.Errorf("restore point %s is %s: it is still in progress (pass --abandoned only when its backup process is gone)", id, rec.Status))
				}
				if rec.JobID != "" {
					// A run still marked running whose process is gone (nobody holds the job's execution lock)
					// is recovered first; a live run keeps the refusal.
					if _, err := store.RecoverStaleBackupJobRun(ctx, st, rec.JobID); err != nil {
						return fmt.Errorf("check the run of job %s: %w", rec.JobID, err)
					}
					if j, ok, err := st.GetBackupJob(ctx, rec.JobID); err == nil && ok && j.LastRunStatus == backup.RunStatusRunning {
						return backupRejected(fmt.Errorf("restore point %s is %s and job %s is running: wait for the run to finish", id, rec.Status, rec.JobID))
					}
				}
				if err := backup.DeletableErr(rec, time.Now()); err != nil {
					return backupRejected(err)
				}
				if rec, _, err = env.Catalog.UpdateStatus(ctx, id, backup.StatusFailed, nil); err != nil {
					return fmt.Errorf("mark %s failed: %w", id, err)
				}
			}
			res, err := env.DeleteRecord(ctx, rec) // audited, also when refused
			if errors.Is(err, backup.ErrInvalid) {
				return backupRejected(err)
			}
			if err != nil {
				return err
			}
			if asJSON {
				return printJSON(cmd.OutOrStdout(), res)
			}
			fmt.Fprintf(cmd.OutOrStdout(), "restore point %s (%s) deleted; %d object(s) removed\n", id, res.Status, len(res.DeletedObjects))
			return nil
		},
	}
	cmd.Flags().StringVar(&id, "id", "", "restore point (backup) ID")
	cmd.Flags().BoolVar(&abandoned, "abandoned", false, "the record is queued/uploading/verifying but its backup process is gone: mark it failed, then delete it")
	cmd.Flags().BoolVar(&asJSON, "json", false, "print JSON")
	return cmd
}

func newBackupRestoreCmd() *cobra.Command {
	var id, source, toTime, targetDB, targetDir string
	var tunnelProfile, tunnelSSH, tunnelUser, tunnelIdentity, tunnelKnownHosts, targetCAEnv string
	var target backup.ConnSpec
	var yes, dryRun, targetDeployment bool
	var confirmTarget string
	var threads int
	var objects []string
	cmd := &cobra.Command{
		Use:   "restore",
		Short: "Restore a backup (or a source to a point in time) into a NEW database or directory",
		Long: `Restore --id <backup> as is, or --source <identity> --to-time <RFC3339> (point-in-time: the base
backup is chosen automatically and archived logs are replayed up to the target time). The target is
always new: --target-database must not exist on the target server (logical backups), --target-dir must
not exist or be empty (physical backups: pg_basebackup). The source is never written.
Passwords come from the environment variable named by --target-password-env.`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			if (id == "") == (source == "") {
				return backupUsageErr("exactly one of --id and --source is required")
			}
			if source != "" && toTime == "" {
				return backupUsageErr("--source needs --to-time")
			}
			if !dryRun {
				if targetDeployment {
					if targetDB != "" || targetDir != "" {
						return backupUsageErr("--target-deployment cannot be combined with a database or directory")
					}
				} else if (targetDB == "") == (targetDir == "") {
					return backupUsageErr("specify one of --target-database, --target-dir or --target-deployment")
				}
			}
			if target.PasswordEnv != "" && !backup.ValidEnvName(target.PasswordEnv) || target.URIEnv != "" && !backup.ValidEnvName(target.URIEnv) {
				return backupUsageErr("invalid or reserved environment variable name for the target secret")
			}
			if err := runner.ValidateRestoreThreads(threads); err != nil {
				return backupUsageErr(err.Error())
			}
			if err := runner.ValidateRestoreObjects(objects); err != nil {
				return backupUsageErr(err.Error())
			}
			var at *time.Time
			if toTime != "" {
				t, err := time.Parse(time.RFC3339, toTime)
				if err != nil {
					return backupUsageErr("--to-time must be RFC3339")
				}
				at = &t
			}
			ctx, stop := signal.NotifyContext(cmd.Context(), syscall.SIGTERM, os.Interrupt)
			defer stop()
			st, err := openBackupStoreOnly(ctx)
			if err != nil {
				return err
			}
			defer st.Close()
			env, err := backupRunnerEnv(st, cmd.OutOrStdout())
			if err != nil {
				return err
			}
			var chosen *backup.Record
			if id != "" {
				rec, ok, err := env.Catalog.Get(ctx, id)
				if err != nil || !ok {
					return backupUsageErr("backup not found")
				}
				if err := backup.RequireComplete(rec, "restored"); err != nil {
					return backupRejected(err)
				}
				chosen, source = &rec, rec.Source
			}
			all, err := env.Catalog.ListAll(ctx, backup.Filter{Source: source, Status: backup.StatusComplete}, 0)
			if err != nil {
				return err
			}
			plan, err := runner.PlanRestore(all, chosen, at)
			if err != nil {
				return exitcode.New("restore_plan", exitcode.Rejected, err.Error(), err)
			}
			if dryRun {
				return printJSON(cmd.OutOrStdout(), plan)
			}
			if !yes {
				return backupUsageErr("restores need --yes (the target must be new; nothing is overwritten)")
			}
			if targetCAEnv != "" {
				if !backup.ValidEnvName(targetCAEnv) || os.Getenv(targetCAEnv) == "" {
					return backupUsageErr("--target-ca-env must name a variable containing the target CA")
				}
				target.CACertPEM = os.Getenv(targetCAEnv)
			}
			base := plan.Base()
			if base.Engine == backup.EngineMongoDB {
				uri, err := runner.MongoURI(os.Getenv, target)
				if err != nil {
					return backupUsageErr(err.Error())
				}
				destination, err := runner.MongoRestoreDestination(uri, targetDB)
				if err != nil {
					return backupUsageErr(err.Error())
				}
				if confirmTarget != destination {
					return backupUsageErr("confirm the MongoDB restore with --confirm-target " + destination)
				}
			} else if targetDeployment {
				return backupUsageErr("--target-deployment applies only to MongoDB")
			}
			if tunnelProfile != "" && (tunnelSSH != "" || tunnelUser != "" || tunnelIdentity != "" || tunnelKnownHosts != "") {
				return backupUsageErr("--tunnel-profile cannot be combined with inline SSH tunnel options")
			}
			if tunnelProfile != "" || tunnelSSH != "" {
				if target.URIEnv != "" {
					return backupUsageErr("ssh tunnel cannot be used with a connection URI; use host/port/user")
				}
				settings := &backup.SSHTunnel{Profile: tunnelProfile}
				if tunnelSSH != "" {
					address := tunnelSSH
					if !strings.Contains(address, ":") {
						address = net.JoinHostPort(address, "22")
					}
					host, portText, err := net.SplitHostPort(address)
					if err != nil {
						return backupUsageErr("invalid SSH bastion address")
					}
					port, err := strconv.Atoi(portText)
					if err != nil || port < 1 || port > 65535 {
						return backupUsageErr("invalid SSH bastion port")
					}
					settings = &backup.SSHTunnel{Host: host, Port: port, User: tunnelUser, IdentityRef: tunnelIdentity, KnownHostsRef: tunnelKnownHosts}
				}
				engine := map[string]string{backup.EngineMySQL: backup.ConnMySQL, backup.EnginePostgres: backup.ConnPostgres, backup.EngineMongoDB: backup.ConnMongoDB}[base.Engine]
				host, port, closeTunnel, err := openManagedBackupTunnel(ctx, st, backup.Connection{Engine: engine, Host: target.Host, Port: target.Port, SSHTunnel: settings})
				if err != nil {
					return fmt.Errorf("start restore ssh tunnel: %w", err)
				}
				defer closeTunnel()
				target.Origin = net.JoinHostPort(target.Host, strconv.Itoa(target.Port))
				target.TLSServerName, target.Host, target.Port = target.Host, host, port
			}
			baseRec := plan.Base()
			baseMethod := baseRec.Method
			if baseMethod == "" {
				baseMethod = baseRec.Tool
			}
			switch baseMethod {
			case backup.MethodMySQLDump, backup.MethodMariaDBDump:
				if threads > 1 {
					return backupUsageErr("parallel restore is not available for mysqldump backups")
				}
				if len(objects) > 0 && at != nil {
					return backupUsageErr("partial restore with point-in-time recovery is not supported for MySQL")
				}
			case backup.MethodPGBaseBackup:
				if threads > 0 {
					return backupUsageErr("parallel restore is not available for physical backups")
				}
				if len(objects) > 0 {
					return backupUsageErr("partial restore is not available for physical backups")
				}
			case backup.MethodMongodump:
				if len(objects) > 0 && (baseRec.Details == nil || baseRec.Details["databases"] == "") {
					return backupUsageErr("partial restore is not available for whole-deployment MongoDB backups")
				}
			case backup.MethodPGDump:
				// supported
			default:
				if threads > 0 {
					return backupUsageErr("parallel restore is not available for " + baseMethod + " backups")
				}
				if len(objects) > 0 {
					return backupUsageErr("partial restore is not available for " + baseMethod + " backups")
				}
			}
			// Pin the base and the log segments so a prune (the web server's hourly retention runs in
			// another process) cannot delete them while they are being restored.
			pinned, release, err := env.PinPlan(ctx, plan)
			if err != nil {
				return backupRejected(fmt.Errorf("restore point is no longer available: %w", err))
			}
			defer release()
			return pinLapse(pinned, env.Restore(pinned, plan, runner.RestoreTarget{
				Conn:       target,
				Database:   targetDB,
				Deployment: targetDeployment,
				Dir:        targetDir,
				Threads:    threads,
				Objects:    objects,
			}))
		},
	}
	cmd.Flags().StringVar(&id, "id", "", "backup to restore")
	cmd.Flags().StringVar(&source, "source", "", "source identity (with --to-time)")
	cmd.Flags().StringVar(&toTime, "to-time", "", "point-in-time target (RFC3339)")
	cmd.Flags().StringVar(&target.Host, "target-host", "", "target server host")
	cmd.Flags().IntVar(&target.Port, "target-port", 0, "target server port")
	cmd.Flags().StringVar(&target.User, "target-user", "", "target server user")
	cmd.Flags().StringVar(&target.PasswordEnv, "target-password-env", "", "environment variable holding the target password")
	cmd.Flags().StringVar(&target.URIEnv, "target-uri-env", "", "MongoDB: environment variable holding the target URI")
	cmd.Flags().StringVar(&target.TLSMode, "target-tls-mode", "", "target TLS policy (disable, require, verify-ca or verify-full)")
	cmd.Flags().StringVar(&targetCAEnv, "target-ca-env", "", "environment variable containing the target CA PEM")
	cmd.Flags().StringVar(&targetDB, "target-database", "", "new database to create (logical restores)")
	cmd.Flags().BoolVar(&targetDeployment, "target-deployment", false, "restore a MongoDB deployment backup into an empty deployment")
	cmd.Flags().StringVar(&confirmTarget, "confirm-target", "", "MongoDB endpoint and database or /* for a deployment restore")
	cmd.Flags().StringVar(&targetDir, "target-dir", "", "new data directory (physical restores)")
	cmd.Flags().IntVar(&threads, "threads", 0, "parallel restore workers (1..16, pg_dump/mongodump only)")
	cmd.Flags().StringSliceVar(&objects, "objects", nil, "comma-separated or repeatable list of tables/collections to restore")
	cmd.Flags().StringVar(&tunnelProfile, "tunnel-profile", "", "saved SSH tunnel profile in the metadata database")
	cmd.Flags().StringVar(&tunnelSSH, "tunnel-ssh", "", "optional SSH bastion host[:port]")
	cmd.Flags().StringVar(&tunnelUser, "tunnel-user", "", "SSH username")
	cmd.Flags().StringVar(&tunnelIdentity, "tunnel-identity-file", "", "SSH private key (or SSH_AUTH_SOCK)")
	cmd.Flags().StringVar(&tunnelKnownHosts, "tunnel-known-hosts", "", "SSH known_hosts file")
	cmd.Flags().BoolVar(&yes, "yes", false, "confirm the restore")
	cmd.Flags().BoolVar(&dryRun, "dry-run", false, "print the restore plan (base, chain, logs) only")
	return cmd
}

func newBackupLogArchiveCmd() *cobra.Command {
	var jobID, staging string
	cmd := &cobra.Command{
		Use:   "log-archive",
		Short: "Continuously archive binlog/WAL/oplog of a job's source for point-in-time recovery",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			if !backup.ValidID(jobID) {
				return backupUsageErr("--job-id is required")
			}
			ctx, stop := signal.NotifyContext(cmd.Context(), syscall.SIGTERM, os.Interrupt)
			defer stop()
			st, err := openBackupStoreOnly(ctx)
			if err != nil {
				return err
			}
			defer st.Close()
			job, ok, err := st.GetBackupJob(ctx, jobID)
			if err != nil || !ok || job.IsCustom() || !job.LogArchive {
				return backupUsageErr("backup job not found or log archiving is off")
			}
			if err := backup.ValidatePITR(job); err != nil {
				return fmt.Errorf("cannot archive logs for job %s: %w", jobID, err)
			}
			if job, err = resolveJobConnection(ctx, st, job, os.Getenv); err != nil {
				return err
			}
			env, err := backupRunnerEnv(st, cmd.OutOrStdout())
			if err != nil {
				return err
			}
			revision := job.UpdatedAt
			// One archiver per job across instances; stop when the job definition changes.
			return st.Locked(ctx, "backup-log-archive:"+jobID, func(lctx context.Context) error {
				actx, cancel := context.WithCancel(lctx)
				defer cancel()
				go func() {
					for actx.Err() == nil {
						time.Sleep(5 * time.Second)
						j, ok, err := st.GetBackupJob(actx, jobID)
						if err == nil && (!ok || !j.UpdatedAt.Equal(revision) || !j.LogArchive) {
							cancel()
						}
					}
				}()
				if job.ConnectionID != "" {
					c, ok, err := st.GetBackupConnection(actx, job.ConnectionID)
					if err != nil {
						return err
					}
					if ok && c.SSHTunnel != nil {
						addrHost, addrPort, closeTunnel, err := openManagedBackupTunnel(actx, st, c)
						if err != nil {
							return fmt.Errorf("open ssh tunnel: %w", err)
						}
						defer closeTunnel()
						job.Conn.TLSServerName, job.Conn.Host, job.Conn.Port = job.Conn.Host, addrHost, addrPort
					}
				}
				switch job.Engine() {
				case backup.EnginePostgres:
					return env.ArchiveWAL(actx, job)
				case backup.EngineMongoDB:
					return env.ArchiveOplog(actx, job)
				default:
					dir := staging
					if dir == "" {
						base := os.Getenv("STRAND_BACKUP_TMPDIR")
						if base == "" {
							base = os.TempDir()
						}
						dir = filepath.Join(base, "strand-binlog-"+jobID)
					}
					return env.ArchiveBinlog(actx, job, dir)
				}
			})
		},
	}
	cmd.Flags().StringVar(&jobID, "job-id", "", "managed backup job with log_archive enabled")
	cmd.Flags().StringVar(&staging, "staging-dir", "", "MySQL: local staging directory (default $STRAND_BACKUP_TMPDIR/strand-binlog-<job>)")
	return cmd
}

func newBackupVerifyCmd() *cobra.Command {
	var id, jobID string
	var sample int
	var head, asJSON, testRestore bool
	cmd := &cobra.Command{
		Use:   "verify",
		Short: "Check backup integrity (re-read and decrypt payloads, chains, log continuity)",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			if (id == "") == (jobID == "") {
				return backupUsageErr("exactly one of --id and --job-id is required")
			}
			ctx, stop := signal.NotifyContext(cmd.Context(), syscall.SIGTERM, os.Interrupt)
			defer stop()
			st, err := openBackupStoreOnly(ctx)
			if err != nil {
				return err
			}
			defer st.Close()
			env, err := backupRunnerEnv(st, cmd.ErrOrStderr())
			if err != nil {
				return err
			}
			if id != "" {
				rec, ok, err := env.Catalog.Get(ctx, id)
				if err != nil || !ok {
					return backupUsageErr("backup not found")
				}
				if err := backup.RequireComplete(rec, "verified"); err != nil {
					return backupRejected(err)
				}
				// Pin it so a prune (possibly in another process) does not delete it mid-read.
				pinned, release, err := env.PinRecords(ctx, []string{rec.ID})
				if err != nil {
					return backupRejected(err)
				}
				defer release()
				verr := pinLapse(pinned, env.VerifyBackup(pinned, rec, !head))
				if err := env.Audit(ctx, "backup.verify", map[bool]string{true: "ok", false: "error"}[verr == nil], map[string]any{"backup_id": id}); err != nil {
					return errors.Join(verr, err)
				}
				if verr != nil {
					return verifyErr(verr)
				}
				fmt.Fprintf(cmd.OutOrStdout(), "backup %s verified\n", id)
				return nil
			}
			job, ok, err := st.GetBackupJob(ctx, jobID)
			if err != nil || !ok {
				return backupUsageErr("backup job not found")
			}
			if sample == 0 {
				sample = job.VerifySamplePercent
			}
			// Verification and the test restore read the job's backups: pin them against retention.
			pinned, release, err := env.PinJob(ctx, job.ID)
			if err != nil {
				return err
			}
			defer release()
			rep, err := env.VerifyJob(pinned, job, runner.VerifyOptions{SamplePercent: sample})
			if err != nil {
				return pinLapse(pinned, err)
			}
			if testRestore {
				closeTunnel, err := openScratchTunnel(ctx, st, &job)
				if err != nil {
					return err
				}
				defer closeTunnel()
				res, terr := env.TestRestore(pinned, job)
				if terr = pinLapse(pinned, terr); terr != nil && errors.Is(terr, runner.ErrCheckIncomplete) {
					rep.Unchecked = append(rep.Unchecked, "test restore: "+terr.Error())
				} else if terr != nil {
					rep.Problems = append(rep.Problems, "test restore: "+terr.Error())
				} else {
					fmt.Fprintf(cmd.OutOrStdout(), "test restore: %s\n", res.Detail)
				}
			}
			result := "ok"
			if !rep.OK() {
				result = "error"
			}
			if err := env.Audit(ctx, "backup.verify", result, map[string]any{"job": jobID, "checked": rep.Checked,
				"failed": len(rep.Failed), "problems": rep.Problems, "unchecked": rep.Unchecked}); err != nil {
				return err
			}
			if asJSON {
				if err := printJSON(cmd.OutOrStdout(), rep); err != nil {
					return err
				}
			} else {
				fmt.Fprintf(cmd.OutOrStdout(), "checked %d backup(s), %d fully re-read (%d bytes); %d failed, %d problem(s), %d not checked\n",
					rep.Checked-len(rep.Unchecked), rep.FullReads, rep.Bytes, len(rep.Failed), len(rep.Problems), len(rep.Unchecked))
				for _, f := range append(rep.Failed, rep.Problems...) {
					fmt.Fprintln(cmd.OutOrStdout(), "  "+f)
				}
				for _, f := range rep.Unchecked {
					fmt.Fprintln(cmd.OutOrStdout(), "  not checked (nothing recorded): "+f)
				}
			}
			if len(rep.Failed) > 0 || len(rep.Problems) > 0 {
				return fmt.Errorf("verification found %d failure(s) and %d problem(s)", len(rep.Failed), len(rep.Problems))
			}
			if len(rep.Unchecked) > 0 {
				return fmt.Errorf("verification could not check %d item(s): repository or scratch server unreachable; nothing was recorded for them", len(rep.Unchecked))
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&id, "id", "", "verify one backup")
	cmd.Flags().StringVar(&jobID, "job-id", "", "verify every backup of a job")
	cmd.Flags().IntVar(&sample, "sample", 0, "percent of payloads fully re-read (default: job setting, else 100)")
	cmd.Flags().BoolVar(&head, "head-only", false, "with --id: only check existence, size and digest metadata")
	cmd.Flags().BoolVar(&testRestore, "test-restore", false, "with --job-id: also restore the newest backup into a scratch database and count rows")
	cmd.Flags().BoolVar(&asJSON, "json", false, "print JSON")
	return cmd
}

// fetchManaged downloads a backup through its repository: stored bytes verified against the catalog,
// then (unless raw) decrypted/decompressed with the plaintext SHA-256 verified.
func fetchManaged(ctx context.Context, st store.Store, rec backup.Record, raw, withManifest bool, outPath string) error {
	env, err := backupRunnerEnv(st, io.Discard)
	if err != nil {
		return err
	}
	repo, err := env.OpenRecordRepository(ctx, rec)
	if err != nil {
		return err
	}
	var body io.ReadCloser
	if raw {
		body, _, err = repo.Store.DownloadVerifiedVersion(ctx, rec.ObjectKey, rec.VersionID, rec.Bytes, rec.SHA256)
	} else {
		body, err = repo.OpenPayload(ctx, rec, env.Keys)
	}
	if err != nil {
		return verifyErr(fmt.Errorf("download backup artifact: %w", err))
	}
	defer body.Close()
	if err := writeVerifiedFile(body, outPath); err != nil {
		return verifyErr(err)
	}
	if withManifest {
		return fetchManifest(ctx, repo.Store, rec, outPath+".manifest.json")
	}
	return nil
}

func newBackupKeygenCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "keygen",
		Short: "Print a new random 256-bit backup encryption key (base64)",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			k, err := backup.GenerateKeyBase64(rand.Read)
			if err != nil {
				return err
			}
			fmt.Fprintln(cmd.OutOrStdout(), k)
			return nil
		},
	}
}

func newBackupCopyCmd() *cobra.Command {
	var id, to string
	cmd := &cobra.Command{
		Use:   "copy",
		Short: "Copy a backup to another repository (3-2-1) and catalog the replica",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			if id == "" || to == "" {
				return backupUsageErr("--id and --to-repository are required")
			}
			ctx, stop := signal.NotifyContext(cmd.Context(), syscall.SIGTERM, os.Interrupt)
			defer stop()
			st, err := openBackupStoreOnly(ctx)
			if err != nil {
				return err
			}
			defer st.Close()
			env, err := backupRunnerEnv(st, cmd.ErrOrStderr())
			if err != nil {
				return err
			}
			rec, ok, err := env.Catalog.Get(ctx, id)
			if err != nil || !ok {
				return backupUsageErr("backup not found")
			}
			if err := backup.RequireComplete(rec, "copied"); err != nil {
				return backupRejected(err)
			}
			cp, err := env.Copy(ctx, rec, to)
			if err != nil {
				return err
			}
			fmt.Fprintf(cmd.OutOrStdout(), "backup %s copied to repository %s as %s\n", id, to, cp.ID)
			return nil
		},
	}
	cmd.Flags().StringVar(&id, "id", "", "backup ID")
	cmd.Flags().StringVar(&to, "to-repository", "", "destination repository ID")
	return cmd
}

// pinLapse: a reader cancelled because its restore pin could not be renewed reports that cause instead of a
// bare "context canceled".
func pinLapse(pinned context.Context, err error) error {
	if err == nil {
		return nil
	}
	if cause := context.Cause(pinned); errors.Is(cause, runner.ErrPinLapsed) && !errors.Is(err, runner.ErrPinLapsed) {
		return errors.Join(cause, err)
	}
	return err
}
