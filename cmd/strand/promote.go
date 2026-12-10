package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"time"

	drivermysql "github.com/go-sql-driver/mysql"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/spf13/cobra"

	"strand/internal/config"
	"strand/internal/exitcode"
	"strand/internal/model"
	"strand/internal/objects"
	"strand/internal/promote"
)

// Biến môi trường thay cho --target / --fence (không lộ DSN trong ps).
const (
	envPromoteTargetDSN = "STRAND_PROMOTE_TARGET_DSN"
	envPromoteFenceDSN  = "STRAND_PROMOTE_FENCE_DSN"
)

var (
	promoteTargetDSN        string
	promoteFenceSourceDSN   string
	promotePipelineID       string
	promoteOverrideSeqsJSON string
	promotePeakRate         float64
	promoteSyncIntervalSec  float64
	promoteCatchUpTimeout   time.Duration
	promoteSourceFencedExt  bool
	promoteEngine           string
	promoteAppRole          string
	promoteSchemas          []string
	promoteSourceAppRoles   []string
	promoteFenceTimeout     time.Duration
	promoteRename           map[string]string
	promoteObjectsPost      bool
	promoteObjectsFrom      string
	promoteTargetFromCfg    bool
	promoteFenceFromCfg     bool
)

// isPGDSN nhận diện DSN PostgreSQL dạng URL.
func isPGDSN(dsn string) bool {
	l := strings.ToLower(strings.TrimSpace(dsn))
	return strings.HasPrefix(l, "postgres://") || strings.HasPrefix(l, "postgresql://")
}

func newPromoteCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "promote",
		Short: "Mở quyền ghi cho target sau khi fence source và setval (spec/02 §8, §10)",
		RunE: func(cmd *cobra.Command, args []string) error {
			// DSN có thể kèm mật khẩu: cho phép truyền qua biến môi trường để không lộ trong danh sách
			// tiến trình (Web UI dùng cách này). Cờ dòng lệnh vẫn ưu tiên.
			if promoteTargetDSN == "" {
				promoteTargetDSN = os.Getenv(envPromoteTargetDSN)
			}
			if promoteFenceSourceDSN == "" {
				promoteFenceSourceDSN = os.Getenv(envPromoteFenceDSN)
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
				promoteEndpointSpec{"target", &promoteTargetDSN, promoteTargetFromCfg, envPromoteTargetUser, envPromoteTargetPassword},
				promoteEndpointSpec{"fence", &promoteFenceSourceDSN, promoteFenceFromCfg, envPromoteFenceUser, envPromoteFencePassword},
			); err != nil {
				return err
			}
			if err := normalizeDSNFlags(&promoteTargetDSN, &promoteFenceSourceDSN); err != nil {
				return err
			}
			if promoteTargetDSN == "" {
				return exitcode.New(exitcode.ErrBinlogConfigInvalid, exitcode.InvalidSyntax, "missing required flag --target (or --target-from-config)", nil)
			}
			if promotePipelineID == "" {
				promotePipelineID = "default"
			}
			// Engine of each side: from the config's kind when the connection comes from it (a PostgreSQL
			// keyword/value DSN does not start with postgres://), from the DSN otherwise.
			targetIsPG := isPGDSN(promoteTargetDSN) || (promoteTargetFromCfg && isPGConnKind(pcfg.Target.Kind))
			fenceIsPG := func(endpoint string) bool {
				return isPGDSN(endpoint) || (promoteFenceFromCfg && isPGConnKind(pcfg.Source.Kind))
			}

			targetEndpoint, fenceEndpoint := promoteTargetDSN, promoteFenceSourceDSN
			var objectsSourceEndpoint string
			// Use the saved bastions with the privileged DSNs supplied for cutover.
			if pcfg != nil {
				c := pcfg
				// The pipeline id is the config's name (checkpoint and catch-up rows are keyed by it). With -c
				// and no --pipeline the id stayed "default", so the catch-up check read another pipeline's rows.
				if !cmd.Flags().Changed("pipeline") {
					promotePipelineID = c.Name
				} else if promotePipelineID != c.Name {
					return exitcode.New(exitcode.ErrBinlogConfigInvalid, exitcode.InvalidSyntax,
						fmt.Sprintf("--pipeline %q does not match the name %q in %s", promotePipelineID, c.Name, cfgPath), nil)
				}
				promoteRename = c.Tables.Rename
				cutoverTarget := &config.Config{Target: c.Target}
				cutoverTarget.Target.DSN = targetEndpoint
				closeTarget, err := config.OpenSSHTunnels(cmd.Context(), cutoverTarget)
				if err != nil {
					return err
				}
				defer closeTarget()
				targetEndpoint = cutoverTarget.Target.DSN

				// An emergency cutover without --fence must work when the source
				// and its bastion have both been taken offline.
				needsObjectsSource := promoteObjectsPost && promoteObjectsFrom == ""
				if fenceEndpoint != "" || needsObjectsSource {
					cutoverSource := &config.Config{Source: c.Source}
					if fenceEndpoint != "" {
						cutoverSource.Source.DSN = fenceEndpoint
					}
					closeSource, err := config.OpenSSHTunnels(cmd.Context(), cutoverSource)
					if err != nil {
						if needsObjectsSource || cmd.Context().Err() != nil {
							return err
						}
						fmt.Fprintln(cmd.ErrOrStderr(), err)
						fenceEndpoint = "" // let the existing promote decision flow handle unreachable sources
					} else {
						defer closeSource()
						objectsSourceEndpoint = cutoverSource.Source.DSN
						if fenceEndpoint != "" {
							fenceEndpoint = cutoverSource.Source.DSN
						}
					}
				}
			}
			var seqOverrides map[string]int64
			if promoteOverrideSeqsJSON != "" {
				if err := json.Unmarshal([]byte(promoteOverrideSeqsJSON), &seqOverrides); err != nil {
					return exitcode.New(exitcode.ErrBinlogConfigInvalid, exitcode.InvalidSyntax, fmt.Sprintf("invalid --override-sequences JSON: %v", err), err)
				}
			}

			// --objects-post: nạp định nghĩa trigger/event TRƯỚC khi đụng tới bất kỳ DB nào (đọc source không được thì dừng sớm).
			var objectsSet *objects.Set
			if promoteObjectsPost {
				if promoteEngine == "pg" || promoteEngine == "postgres" || promoteEngine == "postgresql" || targetIsPG {
					return exitcode.New(errObjectsUnsupported, exitcode.Rejected, "--objects-post supports only a MySQL target", nil)
				}
				ocfg, err := objectsConfig()
				if err != nil {
					return fmt.Errorf("--objects-post needs the pipeline config (-c): %w", err)
				}
				if promoteObjectsFrom == "" && objectsSourceEndpoint != "" {
					ocfg.Source.DSN = objectsSourceEndpoint
				}
				if objectsSet, err = loadObjects(cmd.Context(), ocfg, promoteObjectsFrom, false); err != nil {
					return fmt.Errorf("--objects-post: read objects: %w", err)
				}
				c := objectsSet.Counts()
				fmt.Printf("objects post phase: %d trigger, %d event to enable at cutover\n", c[objects.KindTrigger], countEnable(objectsSet))
			}

			// Xác định engine của target: PG hoặc MySQL
			engine := strings.ToLower(strings.TrimSpace(promoteEngine))
			isPG := false
			if engine == "pg" || engine == "postgres" || engine == "postgresql" {
				isPG = true
			} else if engine == "mysql" {
				isPG = false
			} else {
				// auto: nhận diện từ DSN (postgres:// hoặc postgresql://) hoặc từ target.kind với --target-from-config
				isPG = targetIsPG
			}

			logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
			var targetDriver promote.TargetDriver
			var sourceDriver promote.SourceDriver
			var mysqlFence *promote.MySQLSourceDriver // the MySQL source fenced by this run, if any
			var privTargetDB, privSourceDB *sql.DB    // for the privilege check of --dry-run
			privSourcePG := false
			var stateStore promote.StateStore
			var sequences []promote.SequenceInfo
			var objectsHook func(ctx context.Context) error
			var promoter *promote.Promoter // set below; the objects hook records what it changed on it

			if isPG {
				// Kết nối Target DB PostgreSQL
				targetDB, err := config.OpenSQL("pgx", targetEndpoint)
				if err != nil {
					return fmt.Errorf("connect target DB (PG): %w", err)
				}
				defer targetDB.Close()
				privTargetDB = targetDB
				if !cmd.Flags().Changed("schemas") {
					s, err := pipelineSchemas(cmd.Context(), targetDB, pcfg, promotePipelineID, cmd.ErrOrStderr())
					if err != nil {
						return err
					}
					promoteSchemas = s
				}

				pgTargetDriver := promote.NewPGTargetDriver(targetDB, promoteAppRole).
					WithSchemas(promoteSchemas...).
					WithPipeline(promotePipelineID)
				targetDriver = pgTargetDriver
				stateStore = promote.NewPGStateStore(targetDB)

				// Kết nối Source DB (nếu có): PG→PG hoặc MySQL→PG, nhận diện theo DSN của --fence.
				var pgSourceDB *sql.DB
				if fenceEndpoint != "" {
					if fenceIsPG(fenceEndpoint) {
						sourceDB, err := config.OpenSQL("pgx", fenceEndpoint)
						if err != nil {
							return exitcode.New(exitcode.ErrBinlogConfigInvalid, exitcode.InvalidSyntax, fmt.Sprintf("invalid --fence DSN: %v", err), err)
						}
						defer sourceDB.Close()
						pgSourceDB = sourceDB
						privSourceDB, privSourcePG = sourceDB, true
						sourceDriver = promote.NewPGSourceDriver(sourceDB, promoteSourceAppRoles...)
						if len(promoteSourceAppRoles) == 0 {
							// review R06: không biết role ứng dụng thì fence chỉ là default_transaction_read_only
							// (role thường tự đặt lại được) + ngắt session — chặn hợp tác, không phải hàng rào cứng.
							logger.Warn("source fence is advisory without --source-app-roles: sessions are terminated and default_transaction_read_only is set, " +
								"but a role can override it; pass --source-app-roles to also set those roles NOLOGIN")
						}
						pgTargetDriver.WithCatchUpCheck(sourceDB, promotePipelineID, promoteCatchUpTimeout, logger)
					} else {
						sourceDB, err := sql.Open("mysql", fenceEndpoint)
						if err != nil {
							return exitcode.New(exitcode.ErrBinlogConfigInvalid, exitcode.InvalidSyntax, fmt.Sprintf("invalid --fence DSN: %v", err), err)
						}
						defer sourceDB.Close()
						privSourceDB = sourceDB
						mySrc := promote.NewMySQLSourceDriver(sourceDB).WithAppUsers(promoteSourceAppRoles...).WithRename(promoteRename).
							WithFenceTimeout(promoteFenceTimeout).WithLogger(logger)
						defer mySrc.ReleaseFence()
						sourceDriver, mysqlFence = mySrc, mySrc
						pgTargetDriver.WithSourceEngine(model.EngineMySQL).
							WithCatchUpCheck(sourceDB, promotePipelineID, promoteCatchUpTimeout, logger)
					}
				}

				// Khám phá toàn bộ sequences và identity trên PostgreSQL target
				seqs, err := promote.DiscoverPGSequences(cmd.Context(), targetDB, promoteSchemas)
				if err != nil {
					return fmt.Errorf("discover PG sequences: %w", err)
				}
				// Margin theo CACHE của source (02 §8): giá trị session ở source đã giữ trong cache là thứ có
				// thể chưa xuất hiện ở target. Source PG đọc được thì lấy max(CACHE source, CACHE target);
				// không đọc được thì dùng CACHE target, và promoter còn lấy max với CACHE đã lưu bởi đồng bộ
				// định kỳ (đọc từ source).
				if pgSourceDB != nil {
					dctx, cancel := context.WithTimeout(cmd.Context(), 10*time.Second) // source có thể đã chết (failover)
					srcSeqs, err := promote.DiscoverPGSequences(dctx, pgSourceDB, promoteSchemas)
					cancel()
					if err != nil {
						logger.Warn("cannot read sequence CACHE from the source; margin uses the target CACHE", "error", err)
					} else {
						seqs = promote.MergeSourceCache(seqs, srcSeqs)
					}
				}
				sequences = seqs
			} else {
				// Kết nối Target DB MySQL (giữ nguyên 100% hành vi cũ)
				targetDSN := targetEndpoint
				if c, err := drivermysql.ParseDSN(targetEndpoint); err == nil {
					c.ParseTime = true
					targetDSN = c.FormatDSN()
				}
				targetDB, err := sql.Open("mysql", targetDSN)
				if err != nil {
					return fmt.Errorf("connect target DB: %w", err)
				}
				defer targetDB.Close()
				privTargetDB = targetDB

				myTargetDriver := promote.NewMySQLTargetDriver(targetDB)
				myTargetDriver.WithPipeline(promotePipelineID)
				targetDriver = myTargetDriver
				stateStore = promote.NewDBStateStore(targetDB)

				// Kết nối Source DB (nếu có)
				if fenceEndpoint != "" {
					sourceDB, err := sql.Open("mysql", fenceEndpoint)
					if err != nil {
						return exitcode.New(exitcode.ErrBinlogConfigInvalid, exitcode.InvalidSyntax, fmt.Sprintf("invalid --fence DSN: %v", err), err)
					}
					defer sourceDB.Close()
					privSourceDB = sourceDB
					mySrc := promote.NewMySQLSourceDriver(sourceDB).WithAppUsers(promoteSourceAppRoles...).WithRename(promoteRename).
						WithFenceTimeout(promoteFenceTimeout).WithLogger(logger)
					defer mySrc.ReleaseFence()
					sourceDriver, mysqlFence = mySrc, mySrc
					myTargetDriver.WithCatchUpCheck(sourceDB, promotePipelineID, promoteCatchUpTimeout, logger)
				}
				sequences = nil
				if objectsSet != nil {
					// Chạy trước khi mở ghi: tạo trigger + bật event trên target (đang read_only; user có SUPER vẫn tạo được).
					hookDB := targetDB
					objectsHook = func(ctx context.Context) error {
						if dryRun {
							return nil
						}
						// Tắt event của source ở đây (sau fence + catch-up), không phải lúc promote mới bắt đầu: promote
						// lỗi trước fence thì source vẫn phục vụ ứng dụng và không được mất event.
						schedulerWasOn := stopSourceEvents(ctx, logger, fenceEndpoint)
						var sb strings.Builder
						err := runApply(ctx, hookDB, objectsSet, objects.PhasePost, false, &sb)
						fmt.Print(sb.String())
						// For promote rollback: the triggers created and events enabled here, and the source scheduler.
						promoter.RecordCutoverObjects(cutoverTriggers(objectsSet), cutoverEvents(objectsSet), schedulerWasOn)
						if err != nil {
							return fmt.Errorf("objects post phase (triggers + enable events): %v; fix the cause then re-run the same promote command (it resumes before opening writes; apply is idempotent)", err)
						}
						return nil
					}
				}
			}

			if dryRun {
				// The accounts given for the cutover must be able to do every step; the pipeline's own account
				// usually cannot. Checked first and read-only, so a real run does not stop half way.
				pc, err := checkPromotePrivileges(cmd.Context(), privTargetDB, isPG, privSourceDB, privSourcePG,
					promoteAppRole, promoteSchemas, promoteSourceAppRoles)
				if err != nil {
					return err
				}
				for _, n := range pc.Notes {
					fmt.Println("privilege check: note: " + n)
				}
				if len(pc.Missing) > 0 {
					for _, m := range pc.Missing {
						fmt.Println("privilege check: MISSING: " + m)
					}
					return exitcode.New("promote_privileges_missing", exitcode.Rejected,
						"the promote accounts lack privileges: "+strings.Join(pc.Missing, "; ")+
							" (use a promote account such as strand_admin, or grant these)", nil)
				}
				fmt.Println("privilege check: OK")
			}

			cfg := promote.Config{
				PipelineID:             promotePipelineID,
				TargetDSN:              promoteTargetDSN,
				SourceDSN:              promoteFenceSourceDSN,
				DryRun:                 dryRun,
				PeakRate:               promotePeakRate,
				SyncIntervalSec:        promoteSyncIntervalSec,
				SequenceOverrides:      seqOverrides,
				SourceFencedExternally: promoteSourceFencedExt,
			}

			p := promote.NewPromoter(cfg, stateStore, sourceDriver, targetDriver, sequences, logger)
			promoter = p
			if objectsHook != nil {
				p.WithBeforeOpenWrites(objectsHook)
			}

			progress, err := p.Run(cmd.Context())
			if err != nil {
				if progress != nil && progress.State == promote.StateAwaitingOperator {
					fmt.Printf("\n=== PROMOTE NEEDS OPERATOR DECISION ===\n")
					fmt.Printf("Trạng thái pipeline: %s\n", progress.State)
					if !progress.IsStepCompleted(promote.StepFenceSource) {
						fmt.Printf("Không fence được source cũ (không truy cập được hoặc thiếu --fence).\n")
						fmt.Printf("Cô lập source bằng cách khác rồi chạy lại với --source-fenced-externally.\n")
					}
					if progress.DecisionReason == promote.DecisionSourceLostAfterFence {
						fmt.Printf("Source đã bị fence nhưng mất kết nối trước khi xác nhận target đã apply hết log còn lại.\n")
						fmt.Printf("Chờ source quay lại rồi chạy lại promote, hoặc xác nhận failover với --source-fenced-externally (có thể thiếu giao dịch chưa apply).\n")
					}
					if progress.FailoverSummary != "" {
						fmt.Printf("Dữ liệu sẽ mất nếu tiếp tục: %s\n", progress.FailoverSummary)
					}
					if len(progress.SuggestedSequences) > 0 {
						fmt.Printf("Các sequence độc lập không đọc được từ source:\n")
						for _, seqName := range promote.SortedSequenceNames(progress.SuggestedSequences) {
							fmt.Printf("  - %s: gợi ý %d (lần sync cuối hoặc max cột target, + margin)\n", seqName, progress.SuggestedSequences[seqName])
						}
						fmt.Printf("Duyệt hoặc chỉ định giá trị qua --override-sequences '<json>' khi chạy lại.\n")
					}
					// Dòng máy đọc được cho Web (không chứa DSN/bí mật).
					msg := err.Error()
					var xe *exitcode.Error
					if errors.As(err, &xe) {
						msg = xe.Message
					}
					fmt.Println(promote.DecisionFrom(progress, msg).Line())
				}
				return err
			}

			if dryRun {
				fmt.Println("Plan promote (dry-run): OK")
				return nil
			}

			fmt.Printf("Promote pipeline %s thành công. Target đã mở quyền ghi.\n", progress.PipelineID)
			if progress.FailoverSummary != "" {
				fmt.Println(progress.FailoverSummary)
			}
			// Only for a source fenced with FTWRL: on 5.7.8+ and 8.x super_read_only stays on and blocks SUPER too.
			if mysqlFence != nil && mysqlFence.UsesFTWRL(cmd.Context()) {
				fmt.Println("Lưu ý nguồn không có super_read_only (MySQL 5.5/5.6/5.7<5.7.8, MariaDB; fence bằng read_only + FLUSH TABLES WITH READ LOCK): khóa FTWRL nhả khi lệnh này thoát, " +
					"read_only=ON vẫn giữ nhưng KHÔNG chặn user SUPER. Giữ source tắt hoặc read_only và cắt kết nối ứng dụng cho tới khi cut-over xong.")
			}
			return nil
		},
	}

	cmd.Flags().StringVar(&promoteTargetDSN, "target", "", "DSN của cơ sở dữ liệu target (hoặc biến môi trường "+envPromoteTargetDSN+")")
	cmd.Flags().StringVar(&promoteFenceSourceDSN, "fence", "", "DSN của cơ sở dữ liệu source cần fence (hoặc biến môi trường "+envPromoteFenceDSN+")")
	cmd.Flags().BoolVar(&promoteTargetFromCfg, "target-from-config", false, "Dùng kết nối target trong cấu hình (-c): host, port, database, TLS, SSH tunnel; tài khoản thay bằng "+envPromoteTargetUser+"/"+envPromoteTargetPassword+" nếu đặt")
	cmd.Flags().BoolVar(&promoteFenceFromCfg, "fence-from-config", false, "Dùng kết nối source trong cấu hình (-c) để fence; tài khoản thay bằng "+envPromoteFenceUser+"/"+envPromoteFencePassword+" nếu đặt")
	cmd.Flags().StringVar(&promotePipelineID, "pipeline", "default", "ID định danh của pipeline")
	cmd.Flags().StringVar(&promoteOverrideSeqsJSON, "override-sequences", "", "JSON chỉ định giá trị cho các sequence độc lập khi source hỏng")
	cmd.Flags().Float64Var(&promotePeakRate, "peak-rate", 1000, "Tốc độ cấp phát đỉnh r_peak (keys/giây)")
	cmd.Flags().BoolVar(&promoteSourceFencedExt, "source-fenced-externally", false, "Xác nhận source cũ đã bị cô lập bằng cách khác khi Strand không fence được (failover)")
	cmd.Flags().DurationVar(&promoteCatchUpTimeout, "catchup-timeout", 5*time.Minute, "Thời gian tối đa chờ target apply hết log của source ở bước 3")
	cmd.Flags().Float64Var(&promoteSyncIntervalSec, "sync-interval", 5, "Chu kỳ đồng bộ sequence Delta t_sync (giây)")
	cmd.Flags().StringVar(&promoteEngine, "engine", "auto", "Loại CSDL target: mysql | pg | auto (tự động nhận diện từ DSN)")
	cmd.Flags().StringVar(&promoteAppRole, "app-role", "app_rw", "Role ứng dụng trên target PostgreSQL: bị chặn ghi đến bước 5 rồi được cấp quyền ghi")
	cmd.Flags().StringSliceVar(&promoteSourceAppRoles, "source-app-roles", nil, "Role (PG) / user (MySQL) ứng dụng trên source: MySQL kill session của user này sau khi giữ FTWRL. PG: fence đặt NOLOGIN rồi ngắt session (rỗng = chỉ ngắt mọi session client trừ user của Strand, fence mang tính hợp tác)")
	cmd.Flags().DurationVar(&promoteFenceTimeout, "fence-timeout", promote.DefaultFenceTimeout, "Thời gian tối đa chờ FLUSH TABLES WITH READ LOCK và chờ session ứng dụng thoát khi fence source MySQL không có super_read_only (MySQL 5.5/5.6/5.7<5.7.8, MariaDB)")
	cmd.Flags().BoolVar(&promoteObjectsPost, "objects-post", false, "MySQL target: trước khi mở ghi, tạo trigger và bật event (strand objects apply --phase post); cần -c. Tắt event_scheduler trên source khi fence. Lỗi thì dừng, target vẫn read-only")
	cmd.Flags().StringVar(&promoteObjectsFrom, "objects-from", "", "Với --objects-post: đọc định nghĩa từ thư mục strand objects export (khi source không còn truy cập được)")
	cmd.Flags().StringSliceVar(&promoteSchemas, "schemas", []string{"public"}, "Danh sách schema PostgreSQL chứa bảng và sequence cần promote (mặc định với -c: các schema target của pipeline, suy ra từ tables.include/rename; không có -c: public)")

	cmd.AddCommand(newPromoteRollbackCmd())
	return cmd
}

func countEnable(s *objects.Set) int {
	n := 0
	for _, o := range s.Of(objects.KindEvent) {
		if o.EnableStmt != "" && o.Skipped == "" {
			n++
		}
	}
	return n
}

// stopSourceEvents tắt event scheduler của source (đã fence) để event không còn ghi vào source cũ
// (SET GLOBAL không ghi bảng, không vào binlog, chạy được cả dưới FTWRL). Lỗi chỉ cảnh báo: fence vẫn chặn ghi.
// Trả về true khi scheduler đang ON trước đó (promote rollback bật lại).
func stopSourceEvents(ctx context.Context, logger *slog.Logger, fenceEndpoint string) bool {
	if fenceEndpoint == "" || isPGDSN(fenceEndpoint) {
		return false
	}
	db, err := sql.Open("mysql", fenceEndpoint)
	if err != nil {
		logger.Warn("cannot disable the source event scheduler", "error", err)
		return false
	}
	defer db.Close()
	wasOn, err := promote.SourceEventSchedulerOn(ctx, db)
	if err != nil {
		logger.Warn("cannot read the source event scheduler state", "error", err)
	}
	if _, err := db.ExecContext(ctx, "SET GLOBAL event_scheduler = OFF"); err != nil {
		logger.Warn("cannot disable the source event scheduler (the fence still blocks writes)", "error", err)
		return false
	}
	return wasOn
}

// cutoverTriggers / cutoverEvents: what the post phase creates (triggers) and enables (events) on the target.
func cutoverTriggers(s *objects.Set) []string {
	var out []string
	for _, o := range s.Of(objects.KindTrigger) {
		if o.Stmt != "" && o.Skipped == "" {
			out = append(out, o.Qualified())
		}
	}
	return out
}

func cutoverEvents(s *objects.Set) []string {
	var out []string
	for _, o := range s.Of(objects.KindEvent) {
		if o.EnableStmt != "" && o.Skipped == "" {
			out = append(out, o.Qualified())
		}
	}
	return out
}

// pipelineSchemas: the PostgreSQL target schemas promote and promote rollback act on when --schemas is not
// given. With the pipeline config they are derived from it (a MySQL source database lands in the target
// schema of the same name, not in public); without it, or when nothing can be derived, public with a warning.
func pipelineSchemas(ctx context.Context, targetDB *sql.DB, pcfg *config.Config, pipelineID string, warn io.Writer) ([]string, error) {
	if pcfg == nil {
		return []string{"public"}, nil
	}
	schemas, missing, err := promote.PipelineTargetSchemas(ctx, targetDB, pipelineID, pcfg.Tables.Include, pcfg.Tables.Exclude, pcfg.Tables.Rename)
	if err != nil {
		return nil, fmt.Errorf("derive the target schemas from the pipeline config (pass --schemas to set them): %w", err)
	}
	if len(missing) > 0 {
		fmt.Fprintf(warn, "warning: pipeline schema(s) %s not found on the target; ignored\n", strings.Join(missing, ", "))
	}
	if len(schemas) == 0 {
		fmt.Fprintln(warn, "warning: cannot derive the target schemas from tables.include/rename; using public (pass --schemas to set them)")
		return []string{"public"}, nil
	}
	fmt.Fprintf(warn, "target schemas (from the pipeline config; --schemas overrides): %s\n", strings.Join(schemas, ", "))
	return schemas, nil
}
