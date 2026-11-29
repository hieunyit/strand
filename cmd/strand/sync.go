package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/spf13/cobra"

	"strand/internal/admin"
	"strand/internal/config"
	"strand/internal/exitcode"
	"strand/internal/memlimit"
	"strand/internal/pipeline"
)

var syncStartAt string

// CheckpointFlusher là interface thực hiện ghi checkpoint khi dừng an toàn.
type CheckpointFlusher interface {
	FlushCheckpoint(ctx context.Context) error
}

// SyncCoordinator điều phối quá trình chạy pipeline và xử lý SIGTERM.
type SyncCoordinator struct {
	logger          *slog.Logger
	flusher         CheckpointFlusher
	shutdownTimeout time.Duration
	stopCh          chan struct{}
	doneCh          chan struct{}
	mu              sync.Mutex
	running         bool
}

// NewSyncCoordinator khởi tạo SyncCoordinator.
func NewSyncCoordinator(flusher CheckpointFlusher, timeout time.Duration, logger *slog.Logger) *SyncCoordinator {
	if timeout <= 0 {
		timeout = 120 * time.Second // Khớp TimeoutStopSec=120 trong spec/03 §4
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &SyncCoordinator{
		logger:          logger,
		flusher:         flusher,
		shutdownTimeout: timeout,
		stopCh:          make(chan struct{}),
		doneCh:          make(chan struct{}),
	}
}

// Run chạy vòng lặp sync và bắt tín hiệu SIGTERM để ghi checkpoint rồi thoát.
func (c *SyncCoordinator) Run(ctx context.Context) error {
	c.mu.Lock()
	c.running = true
	c.mu.Unlock()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGTERM, os.Interrupt)
	defer signal.Stop(sigCh)

	c.logger.Info("sync coordinator running, waiting for work or stop signal")

	select {
	case <-ctx.Done():
		c.logger.Info("context cancelled, initiating shutdown")
		return c.gracefulStop()
	case sig := <-sigCh:
		c.logger.Info("signal received, initiating graceful shutdown", "signal", sig.String())
		return c.gracefulStop()
	case <-c.stopCh:
		c.logger.Info("stop requested internally, initiating shutdown")
		return c.gracefulStop()
	}
}

// Stop kích hoạt dừng sớm (dùng cho testing hoặc lệnh pause/stop nội bộ).
func (c *SyncCoordinator) Stop() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.running {
		c.running = false
		close(c.stopCh)
	}
}

func (c *SyncCoordinator) gracefulStop() error {
	shutdownCtx, cancel := context.WithTimeout(context.Background(), c.shutdownTimeout)
	defer cancel()

	start := time.Now()
	c.logger.Info("flushing checkpoint before exit...")

	if c.flusher != nil {
		if err := c.flusher.FlushCheckpoint(shutdownCtx); err != nil {
			c.logger.Error("failed to flush checkpoint during shutdown", "error", err)
			return fmt.Errorf("flush checkpoint on shutdown: %w", err)
		}
	}

	elapsed := time.Since(start)
	c.logger.Info("checkpoint flushed and shutdown completed successfully", "duration", elapsed.String())
	return nil
}

var (
	syncStopAt           string
	syncStopAtTime       string
	syncSeedManifest     string
	syncCPUProfile       string
	syncBlockProfile     string
	syncBlockProfileRate int
	syncProfileOverwrite bool
)

func newSyncCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "sync",
		Short: "Chạy pipeline đồng bộ CDC (spec/02 §10, spec/03 §4)",
		RunE: func(cmd *cobra.Command, args []string) (err error) {
			// review R08: --dry-run (cờ persistent "không tác động đích") từng bị bỏ qua, sync chạy thật.
			// sync không có chế độ chạy thử: từ chối trước khi đọc cấu hình hay chạm DSN nào.
			if dryRun {
				return exitcode.New("dry_run_unsupported", exitcode.InvalidSyntax,
					"strand sync does not support --dry-run (it would write to the target); use `strand validate` or `strand plan` to check without side effects", nil)
			}
			if cfgPath == "" {
				return exitcode.New("missing_config_path", exitcode.InvalidSyntax, "missing config file path (use -c or --config)", nil)
			}
			cfg, err := config.LoadFile(cfgPath)
			if err != nil {
				return err
			}
			var stopAtTime time.Time
			if s := strings.TrimSpace(syncStopAtTime); s != "" {
				if stopAtTime, err = time.Parse(time.RFC3339, s); err != nil {
					return exitcode.New("invalid_syntax", exitcode.InvalidSyntax,
						fmt.Sprintf("invalid --stop-at-time %q (want RFC 3339, for example 2026-11-28T08:00:00+07:00): %v", s, err), err)
				}
			}
			if (syncStopAt != "" || !stopAtTime.IsZero()) && cfg.IsMongoDB() {
				return exitcode.New("invalid_syntax", exitcode.InvalidSyntax, "--stop-at / --stop-at-time are not supported for MongoDB pipelines", nil)
			}
			if syncBackground && os.Getenv(bgChildEnv) == "" {
				return startBackground(cmd, cfg)
			}
			defer childPidFileCleanup()()

			prof, err := startProfiling(profileConfig{
				cpuPath:        syncCPUProfile,
				blockPath:      syncBlockProfile,
				blockRate:      syncBlockProfileRate,
				allowOverwrite: syncProfileOverwrite,
			})
			if err != nil {
				return err
			}
			defer func() {
				if prof != nil {
					if pErr := prof.Stop(); pErr != nil {
						slog.Default().Error("stop profiler failed", "error", pErr)
						err = errors.Join(err, fmt.Errorf("stop profiler: %w", pErr))
					}
				}
			}()
			level := slog.LevelInfo
			switch strings.ToLower(cfg.Observability.Log.Level) {
			case "debug":
				level = slog.LevelDebug
			case "warn":
				level = slog.LevelWarn
			case "error":
				level = slog.LevelError
			}
			var handler slog.Handler = slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: level})
			if strings.EqualFold(cfg.Observability.Log.Format, "text") {
				handler = slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level})
			}
			// Ring 200 bản ghi WARN/ERROR cho lệnh admin `events` (Web UI): handler bọc chỉ chép thêm, log không đổi.
			events := admin.NewEventRing(admin.DefaultEventCapacity)
			logger := slog.New(events.Wrap(handler))
			for _, k := range cfg.UnimplementedKeys() {
				if !cfg.IsMongoDB() {
					logger.Warn(config.UnimplementedWarning(k), "key", k)
				}
			}
			// Giới hạn bộ nhớ của Go: resources.memory, nếu không có thì theo cgroup (container, systemd).
			memSoft, memHard, _ := cfg.Resources.Memory.Bytes() // đã kiểm khi nạp cấu hình
			if lim, src := memlimit.Apply(memSoft, memHard, memlimit.OS); src != memlimit.SourceNone {
				logger.Info("Go memory limit set", "limit_mib", lim>>20, "source", src)
			}

			// SIGTERM/SIGINT: ngừng đọc, chờ writer xong, ghi checkpoint rồi thoát (01 §3).
			ctx, stop := signal.NotifyContext(cmd.Context(), syscall.SIGTERM, os.Interrupt)
			defer stop()
			// --stop-at: pipeline hủy ctx này khi đã apply tới điểm dừng — dừng êm như SIGTERM.
			ctx, requestStop := context.WithCancel(ctx)
			defer requestStop()
			if cfg.IsMongoDB() {
				if syncStartAt != "" {
					return exitcode.New("invalid_syntax", exitcode.InvalidSyntax, "--start-at is not supported for MongoDB pipelines", nil)
				}
				return runMongoSync(ctx, cfg, logger, events)
			}
			return pipeline.Run(ctx, pipeline.Options{
				Config:       cfg,
				StartAt:      syncStartAt,
				SeedManifest: syncSeedManifest,
				Logger:       logger,
				Events:       events,
				StopAt:       syncStopAt,
				StopAtTime:   stopAtTime,
				RequestStop:  requestStop,
			})
		},
	}
	cmd.Flags().StringVar(&syncStartAt, "start-at", "", "Vị trí bắt đầu: seed | <gtid> (source MySQL) | <file binlog>:<vị trí> (source MySQL không GTID, ví dụ mysql-bin.000123:4567) | <LSN X/Y> (source PostgreSQL)")
	cmd.Flags().StringVar(&syncStopAt, "stop-at", "", "Dừng CDC tại một vị trí của source rồi thoát (exit 0): <GTID set> | <file binlog>:<vị trí> | <LSN X/Y>. Giao dịch sau vị trí đó chưa được apply; lần chạy sau tiếp từ đó")
	cmd.Flags().StringVar(&syncStopAtTime, "stop-at-time", "", "Dừng CDC sau giao dịch cuối cùng commit ở source trước hoặc đúng thời điểm này (RFC 3339, độ phân giải giây) rồi thoát (exit 0)")
	cmd.Flags().StringVar(&syncSeedManifest, "seed-manifest", "seed.json", "Đường dẫn seed.json khi --start-at seed")
	cmd.Flags().BoolVarP(&syncBackground, "background", "d", false, "Chạy nền: tách khỏi terminal, log ra --log-file, PID ra --pid-file; dừng bằng strand stop -c ...")
	cmd.Flags().StringVar(&syncLogFile, "log-file", "", "Với --background: file log (mặc định <resources.spool.path>/strand.log)")
	cmd.Flags().StringVar(&syncPidFile, "pid-file", "", "Với --background: file pid (mặc định <resources.spool.path>/strand.pid)")
	cmd.Flags().StringVar(&syncCPUProfile, "cpu-profile", "", "Đường dẫn file ghi CPU profile (pprof)")
	cmd.Flags().StringVar(&syncBlockProfile, "block-profile", "", "Đường dẫn file ghi block profile (pprof)")
	cmd.Flags().IntVar(&syncBlockProfileRate, "block-profile-rate", 1, "Tỷ lệ lấy mẫu block profile theo nanosecond (mặc định 1)")
	cmd.Flags().BoolVar(&syncProfileOverwrite, "profile-overwrite", false, "Cho phép ghi đè file profile nếu đã tồn tại")
	return cmd
}

func newSnapshotCmd() *cobra.Command {
	cmd := &cobra.Command{Use: "snapshot", Short: "Snapshot logic bảng khi pipeline đang chạy (spec/02 §10)"}
	var table string
	add := &cobra.Command{
		Use:   "add",
		Short: "Thêm và snapshot một bảng khi pipeline đang chạy",
		RunE: func(cmd *cobra.Command, args []string) error {
			if table == "" {
				return exitcode.New("missing_table", exitcode.InvalidSyntax, "missing --table", nil)
			}
			if dryRun {
				fmt.Printf("snapshot add %s (dry-run)\n", table)
				return nil
			}
			sock, serr := resolveAdminSocket()
			if serr != nil {
				return serr
			}
			if err := admin.NewClient(sock).SnapshotAdd(cmd.Context(), table); err != nil {
				return fmt.Errorf("strand snapshot add failed: %w", err)
			}
			fmt.Printf("Đã bắt đầu snapshot bảng %s\n", table)
			return nil
		},
	}
	add.Flags().StringVar(&table, "table", "", "Bảng schema.table")
	add.Flags().StringVar(&adminSocketPath, "socket", "", "Đường dẫn admin socket UNIX")
	cmd.AddCommand(add)
	return cmd
}
