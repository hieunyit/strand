// Package pipeline nối các tầng của Strand thành một pipeline chạy được (design §1, spec 02
// §3–§6): Reader → Txn Assembler → Router (lọc, rename, bỏ Txn đã apply, range-state của
// snapshot) → Scheduler → Writer pool → Coordinator (compaction). Cặp engine hỗ trợ:
// MySQL→MySQL, MySQL→PostgreSQL, PostgreSQL→PostgreSQL (phần riêng của PG ở engine.go).
package pipeline

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strand/internal/txntrace"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	drivermysql "github.com/go-sql-driver/mysql"
	"github.com/prometheus/client_golang/prometheus"
	"golang.org/x/sync/semaphore"

	"strand/internal/admin"
	"strand/internal/assemble"
	"strand/internal/checkpoint"
	"strand/internal/config"
	"strand/internal/exitcode"
	"strand/internal/governor"
	"strand/internal/metrics"
	"strand/internal/model"
	"strand/internal/mysqlver"
	"strand/internal/reader"
	mysqlreader "strand/internal/reader/mysql"
	pgreader "strand/internal/reader/pg"
	"strand/internal/rowkey"
	"strand/internal/sched"
	"strand/internal/schemagen"
	"strand/internal/seed"
	"strand/internal/snapshot"
	"strand/internal/spool"
	"strand/internal/validate"
	"strand/internal/writer"
)

// Options là tham số chạy một pipeline.
type Options struct {
	Config       *config.Config
	StartAt      string // "" | "seed" | GTID set (chế độ C, source MySQL) | LSN X/Y (source PG)
	SeedManifest string // đường dẫn seed.json khi StartAt = "seed"
	Logger       *slog.Logger
	// ShutdownTimeout: thời gian tối đa chờ writer xong khi nhận SIGTERM (03 §4).
	ShutdownTimeout time.Duration
	// Events: ring buffer WARN/ERROR cho lệnh admin `events` (nil = lệnh trả danh sách rỗng).
	// Chỉ quan sát: Logger đã được bọc bởi ring.Wrap ở nơi tạo Options.
	Events *admin.EventRing
	// StopAt / StopAtTime: điểm dừng CDC (`sync --stop-at` / `--stop-at-time`, xem stop_at.go).
	// RequestStop được gọi khi đã apply tới điểm dừng; nó phải hủy ctx của Run (dừng êm như SIGTERM).
	StopAt      string
	StopAtTime  time.Time
	RequestStop func()
}

// Pipeline là một lần chạy `strand sync`.
type Pipeline struct {
	opts      Options
	cfg       *config.Config
	log       *slog.Logger
	id        string
	strict    bool
	cascade   mysqlCascadePlan
	pgCascade mysqlCascadePlan

	startAtFromConfig bool

	src, dst *sql.DB
	srcDSN   string

	srcEngine, dstEngine model.Engine
	startedAt            time.Time // thời điểm Run bắt đầu (lệnh admin `status`)
	// tableRowsEst: cache ước lượng row từng bảng cho lệnh admin `tables` (nguồn: thống kê source).
	tableRowsEst sync.Map
	// snapProgressPct giữ tiến độ cao nhất đã báo trong lần chạy hiện tại. Generic-key snapshots
	// tạo thêm range khi keyset walk tiến lên, vì vậy Done/Total ranges có thể giảm dù không lùi dữ liệu.
	snapProgressMu  sync.Mutex
	snapProgressPct map[string]float64

	store   checkpoint.CheckpointStore
	release func() error
	epoch   int64

	filter   *tableFilter
	tablesMu sync.RWMutex
	// softRateBits: soft limit IOPS source hiện hành (math.Float64bits), dùng cho nhịp static.
	softRateBits atomic.Uint64
	// govHardRate: hard limit governor thực dùng (strand_governor_limit{kind="hard"}; 0 = không có).
	govHardRate float64
	throughput  rateMeter
	// partRoots: cache partition lá → bảng gốc (source PG, pg_partition.go).
	partRoots pgPartitionRoots
	tables    map[model.TableID]*tableMeta
	state     *localState
	applied0  checkpoint.AppliedSet // tập đã apply lúc khởi động (CP-2)

	sched   *sched.Scheduler
	comp    *checkpoint.Compactor
	orderer *writer.CommitOrderer
	writers []batchWriter
	// laneOn: writer cuối của writers chạy làn tuần tự (laneWorker, model.Txn.Lane).
	laneOn bool
	// strictPar: strict song song (strict_parallel.go).
	strictPar bool
	snap      *snapshot.MySQLSnapshotter

	// Source PG: reader (để báo lwd bền vững), bộ theo dõi LSN cho Vouch, lwd bền vững ở strict.
	pgReader *pgreader.Reader
	// preRoute: trần byte của Txn đang chờ router (sendToRouter / router), xem preRouteBytes.
	preRoute *semaphore.Weighted
	lsns     *lsnTracker
	// Chế độ vị trí binlog (source MySQL không GTID, xem binlogpos.go): posMode, tên gốc file binlog,
	// định danh server nguồn, và khóa kết thúc của Txn router xử lý gần nhất (router tuần tự).
	posMode      bool
	binlogBase   string
	srcIdent     string
	lastRouteEnd uint64
	// curStart/curEnd: khóa bắt đầu/kết thúc của Txn router đang xử lý (đặt bởi checkBinlogTxn, dùng ở noteRouted).
	curStart, curEnd uint64
	strictDurable    atomic.Uint64
	reorderRetry     atomic.Int64 // số batch phải apply lại theo seq vì unique_violation (applyInSeqOrder)
	// MySQL→PG: chuyển giá trị theo typemap (nil = giá trị đi thẳng).
	conv *valueConverter
	// Source PG: xid các Txn đã route chưa xác nhận visible, và phần đọc source của snapshot logic.
	xids     *snapshot.XIDTracker
	pgChunks *snapshot.PGChunkSource

	metrics *metrics.Metrics
	health  *metrics.HealthChecker

	routeMu  sync.Mutex // giữ trong lúc route một Txn; barrier của snapshot lấy khóa này
	seenMu   sync.Mutex
	seenCond *sync.Cond
	seen     checkpoint.AppliedSet // applied0 ∪ mọi Txn router đã xử lý (chỉ source MySQL)

	admitted    atomic.Uint64 // seq lớn nhất đã Admit
	routed      atomic.Uint64 // số Txn route xong (Admit hoặc bỏ vì đã apply); xem drainPrefetch (review R03)
	appliedTxns atomic.Int64
	appliedRows atomic.Int64
	// activity: CDC changes applied per source table (counts and last change), for the Tables view.
	activity tableActivity
	// rowCounts: source row estimates of every pipeline table, refreshed in the background (Tables view).
	rowCounts    rowCountCache
	lastSourceTS atomic.Int64 // SourceTS của Txn mới nhất đã commit ở target
	lastRoutedTS atomic.Int64
	// srcAhead: lần thăm dò đầu source gần nhất (monitor, ≤ 1 lần/giây) thấy source có thay đổi mà reader
	// chưa đọc tới. Lỗi/không biết → false (lagSeconds lùi về cách tính theo hàng đợi nội bộ).
	srcAhead   atomic.Bool
	sourceHead atomic.Uint32
	// stopGate: điểm dừng CDC (nil = không có); stopTripped: đã gặp điểm dừng, router ngừng nhận Txn.
	stopGate    *stopGate
	stopTripped atomic.Bool
	paused      atomic.Bool
	pauseMu     sync.Mutex
	pauseCond   *sync.Cond
	snapPaused  atomic.Bool // tạm dừng riêng phần snapshot logic (strand pause --snapshot)
	bootstrap   atomic.Bool
	// running: khởi động xong (đã quyết định snapshot/verify sau seed). Trước đó admin báo "starting",
	// không bao giờ "synced" — admin socket mở sớm hơn lúc biết có bootstrap hay không.
	running atomic.Bool
	// owned: this instance holds the pipeline lock and its epoch (set once, before the fields the
	// admin socket reads after it); step: what startup is doing (admin `top`, see startup.go).
	owned         atomic.Bool
	step          atomic.Pointer[startupStep]
	retentionRisk atomic.Bool
	// strand top khi bootstrap: số bảng, ước lượng row; breaker để log/hiện lý do. Bảng đang snapshot (có thể
	// nhiều, max_parallel): snapRuns.
	snapTablesTotal atomic.Int64
	snapTablesDone  atomic.Int64
	snapRowsEst     atomic.Int64
	snapRate        rateWindow
	// Auto-seed runs before the rest of the pipeline is built; the admin socket
	// is already open then and reports this progress.
	autoSeeding   atomic.Bool
	autoSeedTotal atomic.Int64
	autoSeedDone  atomic.Int64
	autoSeedRows  atomic.Int64
	autoSeedTable atomic.Pointer[string]
	// autoSeedCopy is the per-table view of the running auto-seed copy.
	autoSeedMu      sync.Mutex
	autoSeedGroup   []string
	autoSeedCopied  map[string]int64
	breaker         *governor.Breaker
	mysqlSignals    *governor.MySQLDBSignalReader
	breakerLogged   time.Time
	verifying       atomic.Bool // chờ verify sau seed (02 §9)
	fullVerify      externalFullVerify
	seedProgress    postSeedProgress
	strictMu        sync.Mutex
	strictApplied   checkpoint.AppliedSet // row toàn cục ở chế độ strict (02 §4 quy tắc 5)
	readyCh         <-chan *model.Txn     // nguồn Txn cho worker (strict: đã sắp theo seq)
	prefetchDir     string
	runtimeSpillDir string
	prefetch        *spool.PebbleSpool
	gov             governor.Governor
	govAlgo         string
	govTick         time.Duration
	// curAvgRow / snapChunkRows: giá trị mặc định cho bảng KHÔNG có snapRun (chỉ test gọi pace/nextChunkRows
	// trực tiếp); bảng đang snapshot dùng trạng thái riêng của nó (snapRun.avgRow / chunkRows) — trước đây
	// hai biến này là của cả pipeline, bảng chạy song song ghi đè lẫn nhau.
	curAvgRow     atomic.Int64
	snapChunkRows atomic.Int64
	// adaptiveChunks: cỡ chunk theo luật 250 ms của governor (chunk_rows = auto, governor ≠ static).
	adaptiveChunks bool
	// snapBucket: token bucket chung của mọi reader snapshot (bootstrap và `snapshot add` chạy song song
	// cùng chia một R, không phải mỗi reader một R).
	snapBucket tokenBucket
	// snapReaders / snapGated: số reader snapshot đang chạy / đang bị giữ ở cổng của pace (cửa sổ L).
	snapReaders atomic.Int32
	// bgWork counts running snapshot work (bootstrap pool, snapshot add): see backgroundWork.
	bgWork    atomic.Int32
	snapGated atomic.Int32
	// snapPacing: số reader đang ở trong pace (giãn nhịp / cổng) — không sắp tới barrier (xem barrierGroup).
	snapPacing atomic.Int32
	// snapRuns: bảng đang snapshot (bootstrap song song và snapshot add) với trạng thái riêng từng bảng.
	snapRunMu sync.Mutex
	snapRuns  map[model.TableID]*snapRun
	// bgroup: lần dừng router dùng chung của các flush chunk (barrier, snapshot_parallel.go).
	bgroup barrierGroup
	// pgSignals: bộ đọc tín hiệu governor của source PG (nil với source MySQL).
	pgSignals *governor.PGDBSignalReader
	touched   *touchedKeys

	runCtx   context.Context
	instance string

	// snapAdding: bảng đang được `snapshot add` (từ lúc nhận lệnh tới khi snapshot xong). Admin xử lý
	// kết nối song song; IsRegistered chỉ đúng sau khi snapshot đã đăng ký range (review R14).
	snapAddMu  sync.Mutex
	snapAdding map[model.TableID]bool
	// joining: bảng nguồn đang vào pipeline lúc chạy (snapshot add, DDL tạo bảng) đã giữ tên đích nhưng
	// chưa vào p.tables. Kiểm trùng tên đích tính cả chúng (reserveTargets), nên hai lệnh đồng thời không
	// cùng qua được với hai bảng nguồn ánh xạ tới một bảng đích.
	joiningMu sync.Mutex
	joining   map[model.TableID]int
	// snapPoolRunning: pool bootstrap (runSnapshots) chưa xong; snapPoolDeferred: pool đã xong nhưng còn
	// snapshot add chạy — "bootstrap finished" được ghi khi cái cuối cùng xong (maybeFinishBootstrap).
	snapPoolRunning  bool
	snapPoolDeferred bool

	failMu  sync.Mutex
	failErr error
	cancel  context.CancelFunc
}

// Run chạy pipeline đến khi ctx bị hủy (dừng an toàn) hoặc gặp lỗi không tự phục hồi.
func Run(ctx context.Context, opts Options) error {
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	if opts.ShutdownTimeout <= 0 {
		opts.ShutdownTimeout = 100 * time.Second
	}
	cfg := opts.Config
	startAtFromConfig := opts.StartAt == "" && cfg.Bootstrap.StartAt != ""
	if startAtFromConfig {
		opts.StartAt = cfg.Bootstrap.StartAt
	}
	srcEngine, dstEngine := engineOf(cfg.Source.Kind), engineOf(cfg.Target.Kind)
	switch {
	case srcEngine == model.EngineMySQL && dstEngine == model.EngineMySQL,
		srcEngine == model.EngineMySQL && dstEngine == model.EnginePG,
		srcEngine == model.EnginePG && dstEngine == model.EnginePG:
	default:
		return exitcode.New(exitcode.ErrBinlogConfigInvalid, exitcode.Rejected,
			fmt.Sprintf("unsupported pipeline %s → %s (supported: mysql→mysql, mysql→postgres, postgres→postgres)",
				cfg.Source.Kind, cfg.Target.Kind), nil)
	}
	// Keep the configured endpoints stable for checkpoint metadata and callers.
	runtimeConfig := *cfg
	closeTunnels, err := config.OpenSSHTunnels(ctx, &runtimeConfig)
	if err != nil {
		return stopRequestedIsClean(ctx, opts.Logger, err)
	}
	defer closeTunnels()
	p := &Pipeline{
		opts:              opts,
		startAtFromConfig: startAtFromConfig,
		cfg:               &runtimeConfig,
		log:               opts.Logger.With("pipeline", cfg.Name),
		id:                cfg.Name,
		strict:            !strings.EqualFold(cfg.Target.CommitOrder, "relaxed"),
		srcEngine:         srcEngine,
		dstEngine:         dstEngine,
		startedAt:         time.Now(),
	}
	if srcEngine == model.EnginePG {
		p.lsns = &lsnTracker{}
		p.xids = snapshot.NewXIDTracker()
	}
	if srcEngine == model.EngineMySQL && dstEngine == model.EnginePG {
		p.conv = newValueConverter()
		p.conv.zeroDate = func(id model.TableID) string { return p.cfg.Tables.ZeroDateFor(id.Schema, id.Table) }
		var zeroSeen sync.Map
		p.conv.onZeroDate = func(id model.TableID, column, policy string) {
			if p.metrics != nil {
				p.metrics.ZeroDateReplacedTotal.WithLabelValues(p.id, id.String(), column, policy).Inc()
			}
			if _, dup := zeroSeen.LoadOrStore(id.String()+"\x00"+column, true); !dup {
				repl := "NULL"
				if policy == "epoch" {
					repl = "1970-01-01 00:00:00"
				}
				p.log.Warn("zero date written as a replacement value (tables.zero_date); later ones in this column are only counted in strand_zero_date_replaced_total",
					"table", id.String(), "column", column, "written_as", repl)
			}
		}
	}
	p.seenCond = sync.NewCond(&p.seenMu)
	p.pauseCond = sync.NewCond(&p.pauseMu)
	p.touched = newTouchedKeys(200000)
	p.fullVerify.done = make(chan struct{})
	return stopRequestedIsClean(ctx, p.log, p.run(ctx))
}

// stopRequestedIsClean: lỗi chỉ do ctx của người gọi bị hủy (SIGINT/SIGTERM tới khi pipeline còn đang
// khởi động: đọc collation, khóa, snapshot...) là dừng theo yêu cầu, không phải lỗi — trả nil (exit 0).
// Chỉ áp dụng khi parent đã bị hủy VÀ lỗi bọc context.Canceled: lỗi thật (kết nối, fence, pipeline tự
// hủy ctx con khi fail — parent vẫn sống) không bọc Canceled hoặc xảy ra khi parent chưa bị hủy nên giữ nguyên.
func stopRequestedIsClean(parent context.Context, log *slog.Logger, err error) error {
	if err != nil && parent.Err() != nil && errors.Is(err, context.Canceled) {
		log.Info("stop requested before the pipeline finished starting; exiting cleanly", "cause", err.Error())
		return nil
	}
	return err
}

func (p *Pipeline) fail(err error) {
	if err == nil {
		return
	}
	p.failMu.Lock()
	first := p.failErr == nil
	if first {
		p.failErr = err
	}
	p.failMu.Unlock()
	if first {
		p.log.Error("pipeline failed", "error", err)
		if p.health != nil {
			p.health.SetFailed(err.Error())
		}
		if exitcode.GetExitCode(err) == exitcode.Fenced && p.metrics != nil {
			p.metrics.FencedTotal.WithLabelValues(p.id).Inc()
		}
		if p.cancel != nil {
			p.cancel()
		}
	}
	p.seenMu.Lock()
	p.seenCond.Broadcast()
	p.seenMu.Unlock()
	p.pauseMu.Lock()
	p.pauseCond.Broadcast()
	p.pauseMu.Unlock()
}

func (p *Pipeline) failed() error {
	p.failMu.Lock()
	defer p.failMu.Unlock()
	return p.failErr
}

func targetDSN(dsn, pipelineID, instance string) (string, error) {
	c, err := drivermysql.ParseDSN(dsn)
	if err != nil {
		return "", err
	}
	if c.Params == nil {
		c.Params = map[string]string{}
	}
	// Giá trị thời gian đến từ binlog dưới dạng chuỗi UTC (reader đặt TimestampStringLocation=UTC).
	c.Params["time_zone"] = "'+00:00'"
	// Giữ nguyên zero date của nguồn cũ (xem mysqlTargetSessionSQLMode).
	c.Params["sql_mode"] = "'" + mysqlTargetSessionSQLMode + "'"
	// Trong bootstrap, row con có thể tới trước row cha (range của bảng cha "Chưa đọc"):
	// target chưa nhất quán về FK cho tới khi snapshot xong. Khi stream, thứ tự cha–con do
	// writeset (FK) bảo đảm. Vì vậy phiên ghi của Strand không kiểm FK (như applier sao chép).
	c.Params["foreign_key_checks"] = "0"
	// Writer gửi câu lệnh dữ liệu theo lô multi-statement (một round-trip cho nhiều câu lệnh);
	// tham số được driver escape phía client.
	c.MultiStatements = true
	c.InterpolateParams = true
	// Nhãn kết nối (performance_schema.session_connect_attrs): instance mới nhận pipeline có thể
	// tìm và ngắt kết nối của instance cũ cùng pipeline_id (fencing ở mức DB, SG-1).
	// FormatDSN của go-sql-driver v1.8.1 bỏ mất ConnectionAttributes, nên gắn thẳng vào DSN.
	attrs := "strand_pipeline:" + pipelineID + ",strand_instance:" + instance
	out := c.FormatDSN()
	sep := "?"
	if strings.Contains(out, "?") {
		sep = "&"
	}
	return out + sep + "connectionAttributes=" + url.QueryEscape(attrs), nil
}

func durationOr(s string, def time.Duration) time.Duration {
	if d, err := time.ParseDuration(strings.TrimSpace(s)); err == nil && d > 0 {
		return d
	}
	return def
}

func (p *Pipeline) run(parent context.Context) (retErr error) {
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	p.cancel = cancel
	p.runCtx = ctx

	p.setStep("connecting to the source")
	adminSrv, err := p.startAdminSocket(true)
	if err != nil {
		return err
	}
	if adminSrv != nil {
		defer adminSrv.Close()
	}
	// review G3: target MySQL so tên bảng đích không phân biệt hoa thường (lower_case_table_names).
	if p.filter, err = newTargetTableFilter(p.cfg.Tables.Include, p.cfg.Tables.Exclude, p.cfg.Tables.Rename, p.dstEngine != model.EnginePG); err != nil {
		return exitcode.New(exitcode.ErrBinlogConfigInvalid, exitcode.InvalidSyntax, err.Error(), err)
	}
	if p.srcEngine == model.EngineMySQL {
		p.filter.online = newOnlineDDL(p.cfg.Schema.OnlineDDL) // P3-02
	}

	// --- Kết nối ---
	p.srcDSN = p.cfg.Source.DSN
	srcDriver, srcSQLDSN := "mysql", p.srcDSN
	// Source MySQL: phiên SQL luôn ở UTC, như reader binlog (TimestampStringLocation=UTC) và phiên ghi
	// target. Trước đây chỉ ép khi target là PG; MySQL→MySQL với source ở múi giờ khác thì snapshot đọc
	// TIMESTAMP theo giờ địa phương rồi ghi vào target UTC — lệch đúng bằng độ lệch múi giờ (review R05).
	switch {
	case p.srcEngine == model.EnginePG:
		srcDriver = "pgx"
	default:
		if srcSQLDSN, err = mysqlSourceUTC(p.srcDSN); err != nil {
			return exitcode.New(exitcode.ErrBinlogConfigInvalid, exitcode.InvalidSyntax, fmt.Sprintf("invalid source DSN: %v", err), err)
		}
	}
	if p.src, err = config.OpenSQL(srcDriver, srcSQLDSN); err != nil {
		return exitcode.New(exitcode.ErrBinlogConfigInvalid, exitcode.InvalidSyntax, fmt.Sprintf("invalid source DSN: %v", err), err)
	}
	defer p.src.Close()
	if err := p.detectBinlogPosMode(ctx); err != nil {
		return err
	}
	host, _ := os.Hostname()
	p.instance = fmt.Sprintf("%s/%d/%d", host, os.Getpid(), time.Now().UnixNano())
	if p.dstEngine == model.EnginePG {
		if p.dst, err = openPGTarget(p.cfg.Target.DSN, pgAppName(p.id, p.instance)); err != nil {
			return exitcode.New(exitcode.ErrBinlogConfigInvalid, exitcode.InvalidSyntax, fmt.Sprintf("invalid target DSN: %v", err), err)
		}
	} else {
		dstDSN, err := targetDSN(p.cfg.Target.DSN, p.id, p.instance)
		if err != nil {
			return exitcode.New(exitcode.ErrBinlogConfigInvalid, exitcode.InvalidSyntax, fmt.Sprintf("invalid target DSN: %v", err), err)
		}
		if p.dst, err = sql.Open("mysql", dstDSN); err != nil {
			return err
		}
	}
	defer p.dst.Close()
	p.dst.SetMaxOpenConns(64)

	// Nguồn MySQL: nhận diện phiên bản một lần (cache theo *sql.DB, các hàm SQL phụ thuộc phiên bản như
	// MySQLPKCodec dùng lại) và từ chối nguồn < 5.7 / MariaDB sớm, trước khi chạm vào dữ liệu.
	if p.srcEngine == model.EngineMySQL {
		defer mysqlver.Forget(p.src)
		ver, err := mysqlver.Cached(ctx, p.src)
		if err != nil {
			return err
		}
		if err := mysqlver.CheckSupported(ver); err != nil {
			return err
		}
		if p.dstEngine == model.EnginePG {
			if err := mysqlver.CheckTargetForSource(ver, "postgres"); err != nil {
				return err
			}
		}
		p.log.Info("source MySQL version", "version", ver.Raw)
	}

	// --- Khóa pipeline, epoch (02 §4 quy tắc 1–2) ---
	if p.dstEngine == model.EnginePG {
		p.store = checkpoint.NewPGStore(p.dst, p.id, p.srcEngine)
	} else {
		p.store = checkpoint.NewMySQLStore(p.dst, p.id, model.EngineMySQL)
	}
	p.setStep("taking the pipeline lock on the target")
	if p.release, err = p.store.Lock(ctx, p.id); err != nil {
		return err
	}
	// The admin socket closes before the lock is released: an instance taking over sees the socket free
	// and can open its own while it starts (Close is idempotent).
	defer func() {
		if adminSrv != nil {
			_ = adminSrv.Close()
		}
		_ = p.release()
	}()
	p.setStep("reading the pipeline state")
	// --- Metadata source ---
	// State cục bộ mở trước khi đọc metadata: các bảng thêm qua `snapshot add` phải vào bộ lọc trước loadTables.
	if p.state, err = openLocalState(p.cfg.Resources.Spool.Path, p.id); err != nil {
		return exitcode.New(exitcode.ErrBinlogConfigInvalid, exitcode.InvalidSyntax, err.Error(), err)
	}
	p.state.targetOf = func(name string) string {
		sc, t, _ := strings.Cut(name, ".")
		return p.filter.Target(model.TableID{Schema: sc, Table: t}).String()
	}
	// Bảng thêm lúc chạy ghi ở target (xem added_tables_target.go): hợp vào state cục bộ, để pipeline
	// chuyển sang máy khác chỉ với YAML, hoặc mất state cục bộ, vẫn giữ chúng trong CDC.
	targetAdded, err := readTargetAddedTables(ctx, p.dst, p.dstEngine, p.id)
	if err != nil {
		return fmt.Errorf("read tables added at runtime from the target metadata: %w", err)
	}
	for _, name := range targetAdded {
		if !slices.Contains(p.state.AddedTables(), name) {
			p.log.Warn("table added with snapshot add is recorded on the target but not in the local state "+
				"(pipeline moved to another host, or local state lost): keeping it in the pipeline", "table", name)
			if err := p.state.AddTable(name); err != nil {
				return err
			}
		}
	}
	addedTables := p.state.AddedTables()
	excludedAddedTables := mergeAddedTables(p.filter, addedTables)
	p.setStep("loading the source table metadata")
	if p.tables, err = p.loadTables(withTableProgress(ctx, p.stepProgress), p.filter); err != nil {
		return fmt.Errorf("load source schema: %w", err)
	}
	p.setStep("checking the source and target tables")
	if !p.cfg.Bootstrap.AutoSeed {
		if err := p.initMySQLCascade(ctx); err != nil {
			return err
		}
	}
	if p.srcEngine == p.dstEngine {
		tables := make([]model.TableID, 0, len(p.tables))
		for id := range p.tables {
			tables = append(tables, id)
		}
		if err := validate.CheckTableOverlap(ctx, p.src, p.dst, p.srcEngine, tables, p.filter.Target); err != nil {
			return err
		}
	}
	{
		tables := make([]model.TableID, 0, len(p.tables))
		for id := range p.tables {
			tables = append(tables, id)
		}
		if err := p.checkTargetConstraints(ctx, tables); err != nil {
			return err
		}
	}
	p.setStep("preparing the metadata tables on the target")
	if err := p.store.EnsureTables(ctx); err != nil {
		return fmt.Errorf("ensure metadata tables: %w", err)
	}
	if err := ensureTargetAddedTables(ctx, p.dst, p.dstEngine); err != nil {
		return fmt.Errorf("ensure metadata tables: %w", err)
	}
	// State cục bộ từ bản cũ (chưa ghi ở target): ghi bổ sung.
	for _, name := range addedTables {
		if !slices.Contains(targetAdded, name) && !slices.Contains(excludedAddedTables, name) {
			if err := recordTargetAddedTable(ctx, p.dst, p.dstEngine, p.id, name); err != nil {
				return fmt.Errorf("record tables added at runtime on the target: %w", err)
			}
		}
	}
	// Đã giữ khóa pipeline: mọi instance khác cùng pipeline_id là instance cũ. Ngắt kết nối
	// target của chúng TRƯỚC khi tăng epoch, vì transaction dở của chúng giữ row lock trên
	// chính row delta mà bước tăng epoch phải cập nhật.
	p.setStep("fencing older instances and advancing the epoch")
	p.killStaleInstances(ctx)
	if p.epoch, err = p.store.AdvanceEpoch(ctx, p.id, fmt.Sprintf("%s/%d", host, os.Getpid()), configHash(p.opts.Config)); err != nil {
		return fmt.Errorf("advance epoch: %w", err)
	}
	p.log = p.log.With("epoch", p.epoch)
	p.log.Info("pipeline lock acquired")
	if reset, err := p.state.noteTargetEpoch(p.epoch); err != nil {
		return err
	} else if reset {
		p.log.Warn("the target checkpoint database was recreated since the last run: forgetting the local copy progress of the old target")
	}
	// Open the admin socket as soon as this instance owns the pipeline: an
	// auto-seed can copy for hours before the rest is built, and a missing
	// socket makes the process look hung ("unreachable"). Commands that need
	// the scheduler or writers wait for ready().
	if adminSrv == nil {
		if adminSrv, err = p.startAdminSocket(false); err != nil {
			return err
		}
		if adminSrv != nil {
			defer adminSrv.Close()
		}
	}
	p.owned.Store(true)
	p.setStep("preparing replication")
	// Mọi ghi snapshot dùng ctx này kiểm epoch trong transaction của chính nó (SG-1, review R07).
	ctx = checkpoint.WithFence(ctx, checkpoint.Fence{PipelineID: p.id, Epoch: p.epoch})
	p.runCtx = ctx

	for _, name := range excludedAddedTables {
		p.log.Warn("table added by `snapshot add` is excluded by tables.exclude (or its name is invalid): exclude wins, dropping it from the pipeline", "table", name)
		if err := p.state.DropAddedTable(name); err != nil {
			return err
		}
		if err := dropTargetAddedTable(ctx, p.dst, p.dstEngine, p.id, name); err != nil {
			return fmt.Errorf("forget an excluded table on the target: %w", err)
		}
	}
	for _, name := range addedTables {
		sc, t, _ := strings.Cut(name, ".")
		if _, ok := p.tables[model.TableID{Schema: sc, Table: t}]; !ok && p.filter.Included(model.TableID{Schema: sc, Table: t}) {
			p.log.Warn("table added by `snapshot add` no longer exists on source: skipping it", "table", name)
		}
	}
	if len(p.tables) == 0 {
		return exitcode.New(exitcode.ErrBinlogConfigInvalid, exitcode.Rejected, "no source table matches tables.include", nil)
	}
	for id, m := range p.tables {
		if len(m.PK) == 0 {
			return p.missingKeyError(ctx, id, m)
		}
		if m.Keyless {
			if err := p.checkKeylessTargetCollations(ctx, id, m); err != nil {
				return err
			}
			p.log.Warn("table has no key: running in keyless mode (rows matched on ALL columns, one at a time; each UPDATE/DELETE scans the target table unless an index helps; verify is count+checksum only)", "table", id.String())
		} else if m.KeyName != rowkey.PrimaryName {
			p.log.Info("table has no primary key: using a NOT NULL unique index as the row key", "table", id.String(), "key", keyLabel(m))
		}
	}
	if err := p.checkGroupReplicationKeyless(ctx); err != nil {
		return err
	}
	{
		ids := make([]model.TableID, 0, len(p.tables))
		for id := range p.tables {
			ids = append(ids, id)
		}
		if err := p.checkPGPublication(ctx, ids); err != nil {
			return err
		}
	}
	if p.conv != nil {
		for id := range p.tables {
			if err := p.conv.load(ctx, p.src, id); err != nil {
				return err
			}
		}
	}

	// --- Tập đã apply và điểm bắt đầu ---
	loaded, err := p.store.LoadApplied(ctx)
	if err != nil {
		return fmt.Errorf("load applied set: %w", err)
	}
	// The YAML bootstrap position seeds an empty checkpoint. A CLI flag remains
	// an explicit request and is still rejected when a checkpoint exists.
	hasCheckpoint := hasAppliedCheckpoint(loaded)
	if p.startAtFromConfig && hasCheckpoint {
		p.opts.StartAt = ""
	}
	if err := p.state.resolveAutoSeed(hasCheckpoint); err != nil {
		return err
	}
	if !hasCheckpoint && p.opts.StartAt == "" {
		dropped, err := p.state.forgetWithoutCheckpoint(func(table string) bool {
			sc, t, _ := strings.Cut(table, ".")
			present, err := schemagen.Exists(ctx, p.dst, p.cfg.Target.Kind, p.filter.Target(model.TableID{Schema: sc, Table: t}))
			return err == nil && !present
		})
		if err != nil {
			return err
		}
		if len(dropped) > 0 {
			p.log.Warn("tables marked copied have no target table and there is no checkpoint: copying them again", "tables", strings.Join(dropped, ", "))
		}
	}
	if partial := p.state.autoSeedPartial(); len(partial) > 0 && !p.cfg.Bootstrap.AutoSeed {
		return autoSeedRejected(fmt.Sprintf("an interrupted auto-seed left partial rows in target tables %s; enable bootstrap.auto_seed again so it empties and copies them", strings.Join(partial, ", ")))
	}
	if p.cfg.Bootstrap.AutoSeed {
		if p.opts.StartAt != "" {
			return exitcode.New(exitcode.ErrBinlogConfigInvalid, exitcode.Rejected,
				"bootstrap.auto_seed cannot be combined with --start-at", nil)
		}
		var rowImage string
		if err := p.src.QueryRowContext(ctx, "SELECT @@GLOBAL.binlog_row_image").Scan(&rowImage); err != nil {
			return fmt.Errorf("auto-seed: read source binlog_row_image: %w", err)
		}
		if !strings.EqualFold(rowImage, "FULL") {
			return autoSeedRejected("source binlog_row_image must be FULL")
		}
		if !hasCheckpoint {
			seeded, seedErr := p.autoSeed(ctx, loaded)
			var rejected *exitcode.Error
			if errors.As(seedErr, &rejected) && rejected.Code == exitcode.ErrLogGap && ctx.Err() == nil {
				p.log.Warn("auto-seed binlog point expired before commit; retrying from a fresh snapshot")
				seeded, seedErr = p.autoSeed(ctx, loaded)
			}
			if seedErr != nil {
				return seedErr
			}
			loaded = seeded
			hasCheckpoint = hasAppliedCheckpoint(loaded)
		} else {
			if err := p.checkSeededTargetTables(ctx); err != nil {
				return err
			}
			if err := p.initMySQLCascade(ctx); err != nil {
				return err
			}
			group, err := p.autoSeedTables(ctx, p.cascade)
			if err != nil {
				return err
			}
			for _, table := range group {
				if !p.state.IsDone(table.String()) {
					return autoSeedRejected(fmt.Sprintf("table %s has no completed initial copy at the existing checkpoint", table))
				}
			}
		}
	}

	if len(p.cascade.signatures) > 0 && p.opts.StartAt == "" {
		for id := range p.tables {
			if !p.state.IsDone(id.String()) && (!p.cfg.Bootstrap.AutoSeed || p.cascade.parents[id] || p.cascade.children[id]) {
				return cascadeConfigError(fmt.Sprintf("cascading foreign keys require a consistent initial copy; seed the target and use --start-at seed or its binlog position (table %s still needs a snapshot)", id))
			}
		}
	}
	// A failed logical bootstrap must leave an empty checkpoint so the
	// operator can restore a seed and retry with its start position.
	if !hasCheckpoint && p.opts.StartAt == "" &&
		(p.cfg.Bootstrap.Default == "" || strings.EqualFold(p.cfg.Bootstrap.Default, "logical")) {
		for id, table := range p.tables {
			if table.Keyless {
				return p.keylessPendingError(ctx, id, table)
			}
		}
	}
	var applied checkpoint.AppliedSet
	if p.srcEngine == model.EnginePG {
		if applied, err = p.initialPositionPG(ctx, loaded); err != nil {
			return err
		}
	} else if p.posMode {
		pa, err := p.initialPositionPos(ctx, loaded)
		if err != nil {
			return err
		}
		applied = pa
		p.lastRouteEnd = pa.LwdKey()
	} else {
		ga, ok := loaded.(*checkpoint.MySQLAppliedSet)
		if !ok {
			return exitcode.New(exitcode.ErrBinlogConfigInvalid, exitcode.Rejected,
				"the checkpoint was created in binlog position mode (source without GTID) but the source now has GTID enabled: re-seed the pipeline", nil)
		}
		ma, err := p.initialPosition(ctx, ga)
		if err != nil {
			return err
		}
		applied = ma
	}
	p.applied0 = applied.Clone()
	p.strictApplied = applied.Clone()
	p.seen = applied.Clone()
	p.strictDurable.Store(applied.Lwd().LSN)
	// Spool prefetch của `seed apply` (02 §9): phủ phần log từ P mà source/archive có thể đã xóa.
	p.prefetchDir = filepath.Join(p.cfg.Resources.Spool.Path, "prefetch")
	streamFrom := applied.Clone()
	if fi, err := os.Stat(p.prefetchDir); err == nil && fi.IsDir() && p.posMode {
		return rejectBinlogPos("spool prefetch of `seed apply`")
	}
	if fi, err := os.Stat(p.prefetchDir); err == nil && fi.IsDir() && p.srcEngine == model.EngineMySQL {
		var opts []spool.Option
		bucket, prefix, berr := spool.BucketFromURI(p.cfg.Resources.Spool.Overflow)
		if berr != nil {
			return exitcode.New(exitcode.ErrBinlogConfigInvalid, exitcode.InvalidSyntax, berr.Error(), berr)
		}
		if bucket != nil {
			opts = append(opts, spool.WithBucket(bucket, prefix))
		}
		if p.prefetch, err = spool.New(p.prefetchDir, opts...); err != nil {
			return fmt.Errorf("open prefetch spool: %w", err)
		}
		defer p.prefetch.Close()
		it, err := p.prefetch.Iter(ctx, model.Pos{})
		if err != nil {
			return err
		}
		n := 0
		for {
			t, err := it.Next(ctx)
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				it.Close()
				// Không được nuốt lỗi: đếm thiếu ở đây biến thành log_gap giả (hoặc bỏ sót Txn).
				return fmt.Errorf("read prefetch spool: %w", err)
			}
			if !applied.Contains(t.SourcePos) {
				if _, err := p.archiveIdentityChecker(t, true); err != nil {
					it.Close()
					return fmt.Errorf("validate prefetch identity before covering its position: %w", err)
				}
			}
			streamFrom.Add(t.SourcePos)
			n++
		}
		it.Close()
		p.log.Info("prefetch spool found", "transactions", n)
	}
	if p.srcEngine == model.EngineMySQL && !p.posMode { // chế độ vị trí: initialPositionPos đã kiểm file còn trên source
		// Source PG: slot quyết định log còn đọc được (reader.Start trả log_gap khi slot đã vượt lwd).
		if err := p.checkLogAvailable(ctx, streamFrom.(*checkpoint.MySQLAppliedSet)); err != nil {
			return err
		}
	}

	// Bảng không còn trong bộ lọc: quên trạng thái "đã snapshot" (thêm lại sau này phải snapshot lại,
	// vì event của nó đã bị bỏ qua trong thời gian bị loại).
	for _, name := range p.state.DoneTables() {
		s, t, _ := strings.Cut(name, ".")
		if _, ok := p.tables[model.TableID{Schema: s, Table: t}]; !ok {
			if err := p.state.SetDone(name, false); err != nil {
				return err
			}
		}
	}
	if err := p.checkTableTargets(); err != nil {
		return err
	}
	var pending []model.TableID
	for id := range p.tables {
		if !p.state.IsDone(id.String()) {
			pending = append(pending, id)
		}
	}
	sort.Slice(pending, func(i, j int) bool { return pending[i].String() < pending[j].String() })
	for _, id := range pending {
		if m := p.tables[id]; m != nil && m.Keyless {
			return p.keylessPendingError(ctx, id, m)
		}
	}
	if p.dstEngine == model.EnginePG && p.cfg.Bootstrap.CreateSchemaAuto() {
		pending, err = orderSnapshotTables(pending, p.tables)
		if err != nil {
			return err
		}
	}

	// invariant: SD-1..4 — chỉ bảng pending được tạo từ schema hiện tại. Bảng Done
	// (seed/restore hoặc --start-at) mà thiếu không được tạo rỗng để che lỗi restore.
	// invariant: CP-1..5, RS-1/2, CO-1/2, SG-1 — đang giữ khóa pipeline, chưa chạy
	// snapshot/worker; tạo schema không thay tập applied, watermark hay thứ tự commit.
	if p.cfg.Bootstrap.CreateSchemaAuto() {
		if err := p.createTargetTables(ctx, pending); err != nil {
			return err
		}
	}
	if err := p.checkMySQLPostgresForeignKeys(ctx); err != nil {
		return err
	}
	// Cột generated ở target không nhận giá trị: đọc sau khi bảng đích chắc chắn đã có.
	if err := p.loadTargetGenerated(ctx, p.tables); err != nil {
		return err
	}
	// review R26: bảng đích và _strand_* trên target MySQL phải là InnoDB.
	if err := p.checkTargetEngines(ctx); err != nil {
		return err
	}

	if p.srcEngine == model.EngineMySQL && p.dstEngine == model.EnginePG {
		// MySQL→PG: bảng có PK không phải một cột số nguyên chỉ được nhận khi RỖNG ở source tại thời
		// điểm này (sau khi vị trí stream đã chốt): mọi row của nó sau đó đều đi qua stream, nên
		// "snapshot" là xóa sạch bảng đích. Bảng còn dữ liệu thì từ chối như trước.
		kept := pending[:0]
		for _, id := range pending {
			if p.tables[id].PKNumeric {
				kept = append(kept, id)
				continue
			}
			empty, err := p.emptyOnSource(ctx, id)
			if err != nil {
				return fmt.Errorf("check %s is empty: %w", id, err)
			}
			if !empty {
				kept = append(kept, id)
				continue
			}
			if err := writer.PGClearTable(ctx, p.dst, p.filter.Target(id)); err != nil {
				return fmt.Errorf("clear target table of %s: %w", id, err)
			}
			if err := p.state.SetDone(id.String(), true); err != nil {
				return err
			}
			p.log.Info("empty source table with a non-integer primary key joins the pipeline without snapshot", "table", id.String())
		}
		pending = kept
	}
	for _, id := range pending {
		if err := p.checkSnapshotKey(ctx, id, p.tables[id]); err != nil {
			return err
		}
	}
	gate, atStop, err := p.newStopGate(applied)
	if err != nil {
		return err
	}
	if gate != nil {
		if len(pending) > 0 {
			names := make([]string, 0, len(pending))
			for _, id := range pending {
				names = append(names, id.String())
			}
			return exitcode.New("invalid_syntax", exitcode.Rejected,
				fmt.Sprintf("--stop-at needs the initial copy to be finished; tables still to copy: %s. Run sync without a stop position until the copy is done", strings.Join(names, ", ")), nil)
		}
		if atStop {
			p.log.Info("the checkpoint already covers the stop position: nothing to apply", "stop_at", gate.desc)
			return nil
		}
		p.stopGate = gate
		p.log.Info("CDC will stop at a position", "stop_at", gate.desc)
	}

	mysqlWriterDB := p.dst
	if len(p.cascade.signatures) > 0 {
		if len(pending) > 0 && !p.cfg.Bootstrap.AutoSeed {
			return cascadeConfigError("cannot run an online snapshot with cascading foreign keys; seed the target from a consistent copy")
		}
		dsn, err := targetDSN(p.cfg.Target.DSN, p.id, p.instance)
		if err != nil {
			return err
		}
		dc, err := drivermysql.ParseDSN(dsn)
		if err != nil {
			return err
		}
		dc.Params["foreign_key_checks"] = "1"
		dc.ClientFoundRows = true
		connector, err := drivermysql.NewConnector(dc)
		if err != nil {
			return err
		}
		mysqlWriterDB = sql.OpenDB(connector)
		defer mysqlWriterDB.Close()
	}
	// --- Observability ---
	p.metrics = metrics.NewMetrics(prometheus.NewRegistry())
	p.health = metrics.NewHealthChecker(2 * time.Minute)
	p.metrics.RegisterDBStats(p.id, "source", p.src)
	p.metrics.RegisterDBStats(p.id, "target", p.dst)
	if mysqlWriterDB != p.dst {
		p.metrics.RegisterDBStats(p.id, "target_writer", mysqlWriterDB)
	}
	if addr := p.cfg.Observability.Metrics; addr != "" {
		ms := metrics.NewServer(addr, p.metrics, p.health, p.log)
		if err := ms.Start(); err != nil {
			return fmt.Errorf("start metrics server: %w", err)
		}
		defer ms.Close()
	}
	// --- Scheduler, writer, coordinator ---
	scfg := sched.DefaultConfig()
	// Trần phần RAM của Txn đã nhận mà chưa ghi xong. Đo (e2e TestMEM_E2E_…): RSS ≈ 2 × phần được tính
	// (GC của Go để heap tới 2 × phần sống), nên 256 MiB ở đây ≈ 512 MiB RSS.
	scfg.MaxPendingBytes = pipelinePendingBytes
	scfg.Serial = p.strict // strict: một writer, apply tuần tự theo seq (xem sched.Config.Serial)
	p.sched = sched.NewScheduler(scfg)
	nWorkers := p.cfg.Resources.Workers.Max
	if nWorkers <= 0 {
		nWorkers = 8
	}
	if p.strict {
		p.orderer = writer.NewCommitOrderer("strict", 1)
		if p.strictParallelOn() && nWorkers > 1 {
			// Strict song song (strict_parallel.go): batch không chung khóa ghi trên nhiều writer, commit
			// theo seq.
			p.orderer.SetParallel(0)
			p.strictPar = true
		} else {
			// strict apply tuần tự (chờ lượt trước khi mở transaction), nên nhiều worker không thêm
			// song song mà chỉ chia nhỏ batch. Một worker gom tối đa các Txn liên tiếp vào một commit.
			nWorkers = 1
		}
	}
	// Làn tuần tự (relaxed, source PG): thêm một writer riêng ở cuối p.writers (laneWorker).
	p.laneOn = p.srcEngine == model.EnginePG && !p.strict
	total := nWorkers
	if p.laneOn {
		total++
	}
	for i := 1; i <= total; i++ {
		var w batchWriter
		if p.dstEngine == model.EnginePG {
			w = writer.NewPGWriter(p.dst, p.id, i, p.epoch)
		} else {
			mw := writer.NewMySQLWriter(mysqlWriterDB, p.id, i, p.epoch)
			mw.SetStatementPipelining(true)
			mw.SetNativeCascades(len(p.cascade.signatures) > 0)
			w = mw
		}
		for id, m := range p.tables {
			setWriterKey(w, p.filter.Target(id), m)
		}
		if p.orderer != nil {
			w.SetCommitOrderer(p.orderer)
		}
		if err := w.EnsureWorkerRow(ctx); err != nil {
			return err
		}
		p.writers = append(p.writers, w)
	}
	// Kết nối target: mỗi writer CDC giữ ≤ 1 kết nối (một transaction mỗi batch), mỗi bảng snapshot đang
	// flush giữ 1 (flush trong barrier, song song tới max_parallel), cộng compactor/fence/truy vấn lẻ. Pool
	// mặc định 64 đủ cho workers.max ≤ 8 và max_parallel ≤ 32; cấu hình lớn hơn thì nới pool để flush
	// snapshot không giành kết nối của writer (và ngược lại).
	snapN := p.snapParallel()
	if need := total + snapN + 8; need > 64 {
		p.dst.SetMaxOpenConns(need)
	}
	if p.srcEngine == model.EnginePG && p.cfg.Bootstrap.Logical.MaxParallel > 1 {
		p.log.Warn("bootstrap.logical.max_parallel is ignored for PostgreSQL sources: tables are snapshotted one at a time",
			"max_parallel", p.cfg.Bootstrap.Logical.MaxParallel)
	}
	ccfg := checkpoint.DefaultCompactorConfig(p.id, p.epoch)
	ccfg.Interval = durationOr(p.cfg.Checkpoint.FlushEvery, 500*time.Millisecond)
	p.comp = checkpoint.NewCompactor(p.dst, p.store, p.id, p.srcEngine, p.dstEngine, ccfg)
	cpWrite := p.metrics.CheckpointWriteDuration.WithLabelValues(p.id)
	p.comp.SetWriteObserver(func(d time.Duration) { cpWrite.Observe(d.Seconds()) })
	if (p.srcEngine == model.EnginePG || p.posMode) && !p.strict {
		// Relaxed: row delta chỉ chứa LSN (hoặc khóa vị trí binlog) tường minh; coordinator dời mốc của row toàn cục tới
		// phần scheduler đã commit, để lwd (và slot) tiến (02 §4 quy tắc 4).
		p.comp.SetVouch(p.vouchGlobal)
	}
	// Gộp row delta còn lại từ lần chạy trước vào row toàn cục TRƯỚC khi worker chạy.
	// Worker cắt delta theo LastGlobal, nên LastGlobal chỉ được là row toàn cục đã commit,
	// không bao giờ là "toàn cục ∪ delta" (nếu không, GTID chỉ có trong delta cũ bị cắt mất
	// khi worker ghi đè row delta của mình: vi phạm CP-1, Txn bị apply lại sau restart).
	if err := p.comp.Compact(ctx); err != nil {
		return fmt.Errorf("startup compaction: %w", err)
	}
	p.comp.Start(ctx)
	// Đăng ký trước rd.Close: LIFO đóng/join reader trước khi chụp trace cuối, cả khi lỗi.
	defer func() {
		if err := txntrace.Dump(); err != nil {
			p.log.Error("transaction trace dump failed", "error", err)
		}
	}()
	defer p.comp.Stop()

	// --- Governor ---
	if err := p.setupGovernor(ctx); err != nil {
		return exitcode.New(exitcode.ErrBinlogConfigInvalid, exitcode.InvalidSyntax, err.Error(), err)
	}
	// Tick đầu tiên trước khi snapshot chạy: breaker phải có hiệu lực ngay từ chunk đầu.
	if p.govAlgo != "static" {
		if err := p.gov.Tick(ctx); err != nil {
			p.log.Warn("initial governor tick failed", "error", err)
		}
	}

	// --- Snapshot ---
	opts := snapshot.DefaultChunkOptions()
	if cr := strings.TrimSpace(p.cfg.Bootstrap.Logical.ChunkRows); cr != "" && !strings.EqualFold(cr, "auto") {
		n, err := strconv.ParseInt(cr, 10, 64)
		if err != nil || n <= 0 {
			return exitcode.New(exitcode.ErrBinlogConfigInvalid, exitcode.InvalidSyntax,
				fmt.Sprintf("bootstrap.logical.chunk_rows must be \"auto\" or a positive number, got %q", cr), nil)
		}
		opts.DefaultChunkRows = n
	}
	if v := strings.TrimSpace(p.cfg.Bootstrap.Logical.ChunkTimeout); v != "" {
		opts.Timeout, _ = time.ParseDuration(v) // đã kiểm ở config.Load
	}
	p.snapChunkRows.Store(opts.DefaultChunkRows)
	p.snap = snapshot.NewMySQLSnapshotter(opts)
	p.snap.Barrier = p.barrier
	if p.posMode {
		p.snap.Pos = &posWatermarks{db: p.src, base: p.binlogBase}
	} else if p.srcEngine == model.EngineMySQL {
		p.snap.SeenGTIDs = func() string {
			p.seenMu.Lock()
			defer p.seenMu.Unlock()
			if seen, ok := p.seen.(*checkpoint.MySQLAppliedSet); ok {
				return seen.String()
			}
			return ""
		}
	}
	p.snap.Pace = p.paceTable
	p.snap.OnFlushed = p.noteSnapFlushed
	snapRows, snapBytes := p.metrics.SnapshotReadRowsTotal.WithLabelValues(p.id), p.metrics.SnapshotReadBytesTotal.WithLabelValues(p.id)
	p.snap.OnRead = func(rows int, bytes int64) {
		snapRows.Add(float64(rows))
		snapBytes.Add(float64(bytes))
	}
	p.snap.OnPhase = func(table model.TableID, startPK, endPK int64, keys, phase string, elapsed time.Duration) {
		p.log.Info("snapshot chunk phase", "table", table.String(), "start_pk", startPK, "end_pk", endPK, "keys", keys,
			"phase", phase, "duration", elapsed.Round(time.Millisecond).String())
	}
	p.snap.OnChunk = func(d snapshot.ChunkDiagnostic) {
		p.log.Info("snapshot chunk", "table", d.Table.String(), "start_pk", d.StartPK, "end_pk", d.EndPK, "keys", d.Keys,
			"rows", d.Rows, "bytes", d.Bytes, "reread", d.Reread,
			"read", d.Read.Round(time.Millisecond).String(), "rendezvous", d.Rendezvous.Round(time.Millisecond).String(),
			"flush", d.Flush.Round(time.Millisecond).String(),
			"barrier_wait", d.BarrierWait.Round(time.Millisecond).String(),
			"target_flush", d.TargetFlush.Round(time.Millisecond).String(),
			"plan_save", d.PlanSave.Round(time.Millisecond).String(),
			"pace", d.Pace.Round(time.Millisecond).String())
	}
	if p.dstEngine == model.EngineMySQL {
		p.snap.OnTargetFlush = func(table model.TableID, d snapshot.TargetFlushDiagnostic) {
			p.log.Info("snapshot flush detail", "table", table.String(),
				"rows", d.Rows, "batches", d.Batches, "attempts", d.Attempts,
				"manager_lock_wait", d.ManagerLockWait.Round(time.Millisecond).String(),
				"merge", d.Merge.Round(time.Millisecond).String(),
				"pool_wait", d.PoolWait.Round(time.Millisecond).String(),
				"session_setup", d.SessionSetup.Round(time.Millisecond).String(),
				"begin", d.Begin.Round(time.Millisecond).String(), "fence", d.Fence.Round(time.Millisecond).String(),
				"delete", d.Delete.Round(time.Millisecond).String(), "upsert", d.Upsert.Round(time.Millisecond).String(),
				"commit", d.Commit.Round(time.Millisecond).String())
		}
	}
	if p.adaptiveChunks {
		p.snap.NextChunkRows = p.nextChunkRows
	}
	p.snap.TargetName = p.filter.Target
	p.snap.LoadPlan = func(t model.TableID) (snapshot.SnapshotPlan, bool) { return p.state.Plan(t.String()) }
	p.snap.SavePlan = func(t model.TableID, pl snapshot.SnapshotPlan) error { return p.state.SetPlan(t.String(), pl) }
	if p.dstEngine == model.EnginePG {
		p.snap.FlushRows = p.pgFlushRows
		p.snap.FlushKeys = p.pgFlushKeys
		p.snap.ClearTarget = func(ctx context.Context, t model.TableID) error { return writer.PGClearTable(ctx, p.dst, t) }
		p.snap.ClearUnread = func(ctx context.Context, t model.TableID, pk string, lo, hi int64, hasRange bool, keys []int64) error {
			return writer.PGDeleteUnread(ctx, p.dst, t, pk, lo, hi, hasRange, keys)
		}
		p.snap.FlushRange = p.pgFlushRange
		p.snap.FlushKeySet = p.pgFlushKeySet
		p.snap.ClearUnreadRange = p.pgClearUnreadRange
		p.snap.ExactKeys = p.exactKeys
		p.snap.FlushExact = p.pgFlushExact
	}
	if p.srcEngine == model.EnginePG {
		snapDB, err := openPGSnapshotSource(p.srcDSN)
		if err != nil {
			return exitcode.New(exitcode.ErrBinlogConfigInvalid, exitcode.InvalidSyntax, fmt.Sprintf("invalid source DSN: %v", err), err)
		}
		defer snapDB.Close()
		p.pgChunks = &snapshot.PGChunkSource{DB: snapDB, Tracker: p.xids, Log: p.log}
		p.snap.Chunks = p.pgChunks
	}

	// --- Reader + Assembler ---
	keyMeta := func(id model.TableID) (assemble.KeyMeta, bool) {
		m := p.table(id)
		if m == nil {
			return assemble.KeyMeta{}, false
		}
		if m.Keyless {
			// Bảng keyless: một khóa hằng cho mọi row (như index prefix) → mọi Txn chạm bảng xung đột nhau và được
			// áp tuần tự theo thứ tự commit, ở cả strict lẫn relaxed; bảng khác vẫn song song.
			km := m.Keys
			km.Unique = append(append([]assemble.UniqueIndex(nil), km.Unique...), assemble.UniqueIndex{Name: assemble.KeylessIndexName, Columns: m.Columns, Prefix: true})
			return km, true
		}
		return m.Keys, true
	}
	spillDir := filepath.Join(p.cfg.Resources.Spool.Path, "spill")
	p.runtimeSpillDir = spillDir
	if err := os.MkdirAll(spillDir, 0o750); err != nil {
		return err
	}
	// Spill files of a run that was killed: the transactions are read again from the source log (the
	// checkpoint did not pass them), so the files are useless; nothing else removed them and every kill
	// during a large transaction leaked its size on disk. The pipeline lock is held and the spool path
	// belongs to this pipeline, so no live run uses them.
	removeStaleSpills(spillDir, p.log)
	var rd reader.Reader
	if p.srcEngine == model.EnginePG {
		slot, pub := p.pgSlotNames()
		prd, err := pgreader.New(pgreader.Config{DSN: p.srcDSN, Slot: slot, Publication: pub,
			// Phần thân Txn streaming / two-phase vượt trần RAM tràn vào spool của pipeline (review R08).
			SpillDir: filepath.Join(p.cfg.Resources.Spool.Path, "pg-reader-"+p.id),
			// Event đã đọc mà assembler chưa xử lý: trần byte, không chỉ số event.
			MaxQueuedBytes: readerBufferedBytes,
			CreateSlot:     p.cfg.Source.CreateSlot, Failover: p.cfg.Source.FailoverSlot,
			ExportOnCreate: len(pending) > 0 && p.cfg.Source.CreateSlot,
			OnReceive:      p.metrics.SourceTraffic(p.id),
			// P3-01b: cung cấp metadata cột hiện tại để pgreader so sánh với RelationMessage của pgoutput.
			TableSchema: func(schema, table string) ([]pgreader.ColumnMeta, bool) {
				p.tablesMu.RLock()
				defer p.tablesMu.RUnlock()
				m := p.tables[model.TableID{Schema: schema, Table: table}]
				if m == nil {
					return nil, false
				}
				return m.PGColumns, true
			}})
		if err != nil {
			return err
		}
		p.pgReader, rd = prd, prd
		// Cổng visibility của snapshot logic (xem snapshot.PGChunkSource.Gate).
		p.setupPGSnapshotGate(ctx, prd)
		if len(pending) > 0 && p.pgChunks.GateErr != nil {
			return exitcode.New(exitcode.ErrBinlogConfigInvalid, exitcode.Rejected,
				fmt.Sprintf("logical snapshot from this PostgreSQL source is not possible: %v", p.pgChunks.GateErr), p.pgChunks.GateErr)
		}
	} else {
		charsets, err := mysqlCollationCharsets(ctx, p.src)
		if err != nil {
			return err
		}
		srcVer, err := mysqlver.Cached(ctx, p.src)
		if err != nil {
			return err
		}
		mrd, err := mysqlreader.New(mysqlreader.Config{DSN: p.srcDSN, ServerID: p.cfg.Source.ServerID, Flavor: srcVer.SyncerFlavor(), CollationCharsets: charsets,
			MaxBufferedBytes: readerBufferedBytes,
			TableInfo:        mysqlreader.NewInfoSchemaProvider(p.src), SchemaHistory: p.state,
			OnReceive: p.metrics.SourceTraffic(p.id),
			RejectDisabledForeignKeys: func(schema, table string) bool {
				return (len(p.cascade.signatures) > 0 || len(p.pgCascade.signatures) > 0) && p.table(model.TableID{Schema: schema, Table: table}) != nil
			}})
		if err != nil {
			return err
		}
		rd = mrd
	}
	rctx, rcancel := context.WithCancel(ctx)
	defer rcancel()
	defer rd.Close()
	asm := assemble.New(assemble.WithKeyMetadataFunc(keyMeta), assemble.WithSpillDir(spillDir),
		assemble.WithKeylessFunc(func(id model.TableID) bool { m := p.table(id); return m != nil && m.Keyless }))
	for id, m := range p.tables {
		asm.Registry().RegisterTable(id.Schema, id.Table, m.PK, m.Columns)
	}
	// Nguồn Txn cho router: spool prefetch (nếu có) trước, rồi stream trực tiếp từ
	// applied ∪ spool (server gửi đúng phần còn thiếu theo GTID).
	txns := make(chan *model.Txn, 128)
	p.preRoute = semaphore.NewWeighted(preRouteBytes)
	asmErr := make(chan error, 1)
	go func() {
		defer close(txns)
		if p.prefetch != nil {
			if err := p.drainPrefetch(rctx, txns); err != nil {
				asmErr <- err
				return
			}
		}
		events, err := rd.Start(rctx, streamFrom)
		if err != nil {
			asmErr <- err
			return
		}
		live, liveErr := asm.Process(rctx, events)
		for {
			select {
			case <-rctx.Done():
				return
			case t, ok := <-live:
				if !ok {
					// Process closes live only after publishing its terminal error.
					if err := <-liveErr; err != nil {
						asmErr <- err
					} else if rctx.Err() == nil {
						asmErr <- errors.New("replication stream ended unexpectedly")
					}
					return
				}
				if !p.sendToRouter(rctx, txns, t) {
					if t.SpillOwned {
						_ = os.Remove(t.SpillPath)
					}
					return
				}
			}
		}
	}()

	// --- Goroutine ---
	var workersWG, bgWG sync.WaitGroup
	wctx, wcancel := workerContext(ctx, p.failed)
	defer wcancel()
	p.readyCh = p.sched.Ready()
	if p.strict {
		ordered := make(chan *model.Txn, 1024)
		go p.strictDispatcher(wctx, p.sched.Ready(), ordered)
		p.readyCh = ordered
	}
	var strictBatches chan strictBatch
	var inflight *inflightSet
	if p.strictPar {
		strictBatches = make(chan strictBatch)
		inflight = newInflightSet(p.dstEngine == model.EnginePG)
		go p.strictBatcher(wctx, p.readyCh, strictBatches, inflight, p.batchLimits())
		p.log.Info("strict commit order with parallel writers: batches without shared keys are written concurrently and committed in source order",
			"writers", len(p.writers))
	}
	for i, w := range p.writers {
		workersWG.Add(1)
		go func(i int, w batchWriter) {
			defer workersWG.Done()
			if p.laneOn && i == len(p.writers)-1 {
				p.laneWorker(wctx, i+1, w)
				return
			}
			if p.strictPar {
				p.strictParallelWorker(wctx, i+1, w, strictBatches, inflight)
				return
			}
			p.worker(wctx, i+1, w)
		}(i, w)
	}
	// Enable both consumers before the router can process its first transaction.
	postSeedPending := p.state.VerifyPending()
	if postSeedPending {
		p.touched.enable(touchPostSeed, true)
		p.fullVerify.arm()
	}
	if strings.EqualFold(p.cfg.Verify.Delta, "on") {
		p.touched.enable(touchDelta, true)
	}
	routerDone := make(chan struct{})
	go func() {
		defer close(routerDone)
		p.router(ctx, txns, asmErr)
	}()
	bgWG.Add(3)
	go func() { defer bgWG.Done(); p.governorLoop(ctx) }()
	bgWG.Add(1)
	go func() { defer bgWG.Done(); p.progressLoop(ctx) }()
	go func() { defer bgWG.Done(); p.monitor(ctx) }()
	go func() { defer bgWG.Done(); p.watchCompactor(ctx) }()
	if p.stopGate != nil {
		bgWG.Add(1)
		go func() { defer bgWG.Done(); p.watchStopIdle(ctx) }()
	}
	if p.pgReader != nil {
		bgWG.Add(2)
		go func() { defer bgWG.Done(); p.pgConfirmLoop(ctx) }()
		go func() { defer bgWG.Done(); p.pgPruneXIDs(ctx) }()
		if !p.cfg.Source.HeartbeatOff() {
			bgWG.Add(1)
			go func() { defer bgWG.Done(); p.pgHeartbeatLoop(ctx) }()
		}
		if p.dstEngine == model.EnginePG {
			stopSeq := p.startSequenceSync(ctx)
			defer stopSeq()
		}
	}
	if len(pending) > 0 {
		p.bootstrap.Store(true)
		bgWG.Add(1)
		p.bgWork.Add(1)
		go func() { defer bgWG.Done(); defer p.bgWork.Add(-1); p.runSnapshots(ctx, pending) }()
	}
	// Sau bootstrap.Store: postSeedVerify chờ snapshot logic xong (seed PG một phần) trước khi verify.
	if postSeedPending {
		p.verifying.Store(true)
		bgWG.Add(1)
		go func() { defer bgWG.Done(); p.postSeedVerify(ctx) }()
	}
	p.running.Store(true)
	p.log.Info("pipeline running", "workers", nWorkers, "strict", p.strict, "snapshot_pending", len(pending),
		"snapshot_max_parallel", snapN,
		"start", applied.(fmt.Stringer).String())

	// --- Chờ dừng ---
	select {
	case <-parent.Done():
		p.log.Info("stop requested: draining")
		rcancel()
		<-routerDone
		if !p.drain(p.opts.ShutdownTimeout) && p.failed() == nil {
			// Txn đã Admit mà chưa commit ở target: checkpoint không vượt qua chúng, lần chạy sau đọc lại
			// từ slot/binlog — không mất, nhưng không phải "dừng sạch".
			p.log.Warn("stopping before every admitted transaction was applied; they will be re-read on restart",
				"lwd", p.sched.Lwd(), "admitted", p.admitted.Load())
		}
	case <-ctx.Done():
	}
	if err := p.failed(); err != nil {
		cancel()
		wcancel()
		workersWG.Wait()
		return err
	}
	wcancel()
	workersWG.Wait()
	cancel()
	bgWG.Wait()

	// Ghi checkpoint lần cuối trước khi thoát (01 §3: dừng an toàn).
	fctx, fcancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer fcancel()
	p.comp.Stop()
	if err := p.comp.Compact(fctx); err != nil {
		return fmt.Errorf("final checkpoint flush: %w", err)
	}
	p.log.Info("pipeline stopped cleanly", "applied_txns", p.appliedTxns.Load(), "reapplied_in_seq_order", p.reorderRetry.Load(),
		"strict_parallel", p.strictPar, "strict_yields", p.orderer.Yields())
	return nil
}

// killStaleInstances ngắt mọi kết nối target của instance khác cùng pipeline_id (sau khi đã
// giữ khóa pipeline, trước khi tăng epoch). Instance cũ bị đóng băng hoặc bị phân vùng có thể đang giữ transaction mở và
// row lock trên target: epoch chặn nó commit, nhưng lock chỉ được nhả khi kết nối bị ngắt.
func (p *Pipeline) killStaleInstances(ctx context.Context) {
	if p.dstEngine == model.EnginePG {
		p.killStalePG(ctx)
		return
	}
	rows, err := p.dst.QueryContext(ctx, `
		SELECT a.PROCESSLIST_ID FROM performance_schema.session_connect_attrs a
		  JOIN performance_schema.session_connect_attrs b ON b.PROCESSLIST_ID = a.PROCESSLIST_ID
		 WHERE a.ATTR_NAME = 'strand_pipeline' AND a.ATTR_VALUE = ?
		   AND b.ATTR_NAME = 'strand_instance' AND b.ATTR_VALUE <> ?`, p.id, p.instance)
	if err != nil {
		p.log.Warn("cannot list stale instance connections", "error", err)
		return
	}
	var ids []int64
	for rows.Next() {
		var id int64
		if rows.Scan(&id) == nil {
			ids = append(ids, id)
		}
	}
	rows.Close()
	for _, id := range ids {
		if _, err := p.dst.ExecContext(ctx, fmt.Sprintf("KILL %d", id)); err != nil {
			p.log.Warn("cannot kill stale instance connection", "id", id, "error", err)
		}
	}
	if len(ids) > 0 {
		p.log.Warn("killed target connections of a previous instance of this pipeline", "connections", len(ids))
	}
}

func configHash(cfg *config.Config) string {
	raw, _ := json.Marshal(cfg)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])[:32]
}

func hasAppliedCheckpoint(loaded checkpoint.AppliedSet) bool {
	switch set := loaded.(type) {
	case *checkpoint.MySQLPosAppliedSet:
		return !set.IsEmpty()
	case *checkpoint.MySQLAppliedSet:
		return set.String() != ""
	case *checkpoint.PGAppliedSet:
		return set.String() != ""
	}
	return false
}

// initialPosition quyết định điểm bắt đầu cho pipeline mới (chế độ A/B/C, 02 §1, §10).
func (p *Pipeline) initialPosition(ctx context.Context, applied *checkpoint.MySQLAppliedSet) (*checkpoint.MySQLAppliedSet, error) {
	empty := applied.String() == ""
	if p.opts.StartAt != "" {
		if !empty {
			return nil, exitcode.New(exitcode.ErrBinlogConfigInvalid, exitcode.InvalidSyntax,
				"--start-at is only valid for a new pipeline; a checkpoint already exists (use strand checkpoint rewind)", nil)
		}
		var setStr, seedIdentity string
		fromSeed := p.opts.StartAt == "seed"
		if fromSeed {
			path := p.opts.SeedManifest
			if path == "" {
				path = "seed.json"
			}
			raw, err := os.ReadFile(path)
			if err != nil {
				return nil, exitcode.New(exitcode.ErrSeedInvariantFailed, exitcode.Rejected, fmt.Sprintf("read seed manifest: %v", err), err)
			}
			var m seed.SeedManifest
			if err := json.Unmarshal(raw, &m); err != nil {
				return nil, exitcode.New(exitcode.ErrSeedInvariantFailed, exitcode.Rejected, fmt.Sprintf("parse seed manifest: %v", err), err)
			}
			if m.LogCoverage != nil && !m.LogCoverage.OK {
				return nil, exitcode.New(exitcode.ErrLogGap, exitcode.DataError, "seed manifest reports log coverage not OK", nil)
			}
			setStr, seedIdentity = m.StartPosition.GTIDSet, m.SourceIdentity
		} else {
			setStr = p.opts.StartAt
		}
		set, err := checkpoint.ParseMySQLGTIDSet(setStr)
		if err != nil || set.String() == "" {
			return nil, exitcode.New(exitcode.ErrBinlogConfigInvalid, exitcode.InvalidSyntax, fmt.Sprintf("invalid start position %q: %v", setStr, err), err)
		}
		// SD-1: seed phải lấy từ đúng topology của source đang nối (như review N09 phía PG), kiểm trước
		// khi ghi bất kỳ trạng thái nào.
		if fromSeed {
			if err := p.checkMySQLSeedSource(ctx, seedIdentity, setStr); err != nil {
				return nil, err
			}
		}
		// Dữ liệu đã có sẵn ở target (seed hoặc --start-at): không snapshot, nhưng phải verify
		// trước khi chuyển sang synced (02 §9; chế độ C: verify bắt buộc).
		if err := p.state.SetVerifyPending(true); err != nil {
			return nil, err
		}
		for id := range p.tables {
			if err := p.state.SetDone(id.String(), true); err != nil {
				return nil, err
			}
		}
		return set, p.writeGlobal(ctx, set.String())
	}
	if !empty {
		return applied, nil
	}
	mode := strings.ToLower(p.cfg.Bootstrap.Default)
	switch mode {
	case "", "logical":
	case "seed", "start_at":
		return nil, exitcode.New(exitcode.ErrBinlogConfigInvalid, exitcode.InvalidSyntax,
			fmt.Sprintf("bootstrap.default=%s requires --start-at for a new pipeline", mode), nil)
	default:
		return nil, exitcode.New(exitcode.ErrBinlogConfigInvalid, exitcode.InvalidSyntax, "unknown bootstrap.default "+mode, nil)
	}
	// Chế độ A: stream từ vị trí hiện tại, mọi bảng được snapshot logic.
	var executed string
	if err := p.src.QueryRowContext(ctx, "SELECT @@GLOBAL.gtid_executed").Scan(&executed); err != nil {
		return nil, fmt.Errorf("read source gtid_executed: %w", err)
	}
	set, err := checkpoint.ParseMySQLGTIDSet(executed)
	if err != nil {
		return nil, err
	}
	for id := range p.tables {
		if err := p.state.SetDone(id.String(), false); err != nil {
			return nil, err
		}
	}
	if set.String() == "" {
		return set, nil // source chưa có transaction nào
	}
	return set, p.writeGlobal(ctx, set.String())
}

func (p *Pipeline) writeGlobal(ctx context.Context, applied string) error {
	err := p.store.WriteGlobal(ctx, checkpoint.Global{PipelineID: p.id, Epoch: p.epoch, Applied: applied})
	if err != nil {
		return exitcode.New(exitcode.ErrFenced, exitcode.Fenced, fmt.Sprintf("write initial checkpoint: %v", err), err)
	}
	return nil
}

// checkLogAvailable: mọi GTID source đã purge phải nằm trong tập đã apply (SD-2, log_gap).
func (p *Pipeline) checkLogAvailable(ctx context.Context, applied *checkpoint.MySQLAppliedSet) error {
	var purged string
	if err := p.src.QueryRowContext(ctx, "SELECT @@GLOBAL.gtid_purged").Scan(&purged); err != nil {
		return fmt.Errorf("read source gtid_purged: %w", err)
	}
	ps, err := checkpoint.ParseMySQLGTIDSet(purged)
	if err != nil {
		return err
	}
	ps.Subtract(applied)
	if missing := ps.String(); missing != "" {
		return exitcode.New(exitcode.ErrLogGap, exitcode.DataError,
			fmt.Sprintf("log gap: source already purged %s which was never applied", missing), nil)
	}
	return nil
}

// ---------------------------------------------------------------------------
// Router
// preRouteBytes: trần RAM của Txn đã ráp xong đang chờ router (kênh txns). Kênh chỉ giới hạn theo số
// (128 Txn, mỗi Txn trong RAM tới ngưỡng tràn đĩa 64 MiB): target chậm làm router chặn ở Admit, và hàng
// đợi trước router có thể giữ hàng GB (review OOM). Txn lớn hơn trần vẫn đi một mình.
const preRouteBytes = 32 << 20

// pipelinePendingBytes: trần sched.MaxPendingBytes của pipeline (xem chỗ dựng scheduler).
const pipelinePendingBytes = 256 << 20

// readerBufferedBytes: trần byte của event đã đọc mà assembler chưa xử lý (mysqlreader.MaxBufferedBytes,
// pgreader.MaxQueuedBytes).
const readerBufferedBytes = 32 << 20

// preRouteCharge: phần của t tính vào preRouteBytes (Txn tràn đĩa: payload trên đĩa, chỉ metadata).
func preRouteCharge(t *model.Txn) int64 {
	b := int64(1024)
	if !t.IsSpilled() && t.Bytes > b {
		b = t.Bytes
	}
	return min(b, preRouteBytes)
}

// sendToRouter gửi t vào kênh của router khi trần RAM trước router còn chỗ; false nếu ctx bị hủy.
func (p *Pipeline) sendToRouter(ctx context.Context, out chan<- *model.Txn, t *model.Txn) bool {
	c := preRouteCharge(t)
	if p.preRoute != nil {
		if err := p.preRoute.Acquire(ctx, c); err != nil {
			return false
		}
	}
	select {
	case out <- t:
		return true
	case <-ctx.Done():
		if p.preRoute != nil {
			p.preRoute.Release(c)
		}
		return false
	}
}

// ---------------------------------------------------------------------------

func (p *Pipeline) router(ctx context.Context, txns <-chan *model.Txn, asmErr <-chan error) {
	for {
		select {
		case <-ctx.Done():
			return
		case t, ok := <-txns:
			if ok && p.preRoute != nil {
				p.preRoute.Release(preRouteCharge(t))
			}
			if !ok {
				// The producer sends the error before closing txns. Process every
				// queued transaction before reporting the final stream failure.
				select {
				case err := <-asmErr:
					if err != nil && ctx.Err() == nil {
						p.fail(fmt.Errorf("replication stream: %w", err))
					}
				default:
				}
				return
			}
			p.waitIfPaused(ctx)
			if ctx.Err() != nil {
				return
			}
			p.routeMu.Lock()
			if g := p.stopGate; g != nil && (p.stopTripped.Load() || g.beyond(t)) {
				dropUnrouted(t)
				p.finishAtStop(ctx, "the next source transaction is after the stop position")
				p.routeMu.Unlock()
				return
			}
			err := p.route(ctx, t)
			if err == nil && p.stopGate != nil && p.stopGate.reachedAfter(t) {
				p.finishAtStop(ctx, "the stop position was applied")
			}
			p.routeMu.Unlock()
			if err != nil {
				if ctx.Err() == nil {
					p.fail(err)
				}
				return
			}
			p.routed.Add(1) // review R03
		}
	}
}

func (p *Pipeline) markSeen(pos model.Pos) {
	p.seenMu.Lock()
	if p.srcEngine == model.EngineMySQL && !p.posMode {
		// Chỉ snapshot (source MySQL) đọc p.seen; với PG tập LSN tường minh sẽ phình mãi. Chế độ vị trí
		// binlog không có snapshot nên không cần.
		p.seen.Add(pos)
	}
	p.seenCond.Broadcast()
	p.seenMu.Unlock()
}

// routedBefore: pos is a GTID already routed in this run (MySQL GTID mode keeps them in p.seen).
func (p *Pipeline) routedBefore(pos model.Pos) bool {
	if p.srcEngine != model.EngineMySQL || p.posMode || pos.GTID == "" || p.seen == nil {
		return false
	}
	p.seenMu.Lock()
	defer p.seenMu.Unlock()
	return p.seen.Contains(pos)
}

func (p *Pipeline) table(id model.TableID) *tableMeta {
	p.tablesMu.RLock()
	defer p.tablesMu.RUnlock()
	return p.tables[id]
}

func (p *Pipeline) route(ctx context.Context, t *model.Txn) error {
	// Routing consumes runtime input even when its checkpoint is already applied.
	// A decoded prefetch sidecar remains owned by its durable spool.
	var ownedInput string
	if t.SpillOwned && t.SpillPath != "" {
		ownedInput = t.SpillPath
		defer func() {
			if ownedInput != "" {
				_ = os.Remove(ownedInput)
			}
		}()
	}
	pos := t.SourcePos
	if p.posMode {
		if _, _, err := p.checkBinlogTxn(t); err != nil {
			return err
		}
	}
	if p.xids != nil {
		// Trước range-state: snapshot logic phải chờ Txn này visible (snapshot.XIDTracker).
		p.xids.Add(t.XID)
	}
	if skipEmptyPGTxn(p.strict, t) {
		txntrace.Put(txntrace.Skipped, pos.LSN, t.XID, 0, 1, 0)
		p.noteRouted(pos, 0) // Txn PG rỗng: không có gì để apply
		return nil
	}
	if p.applied0.Contains(pos) {
		txntrace.Put(txntrace.Skipped, pos.LSN, t.XID, 0, 2, 0)
		p.markSeen(pos) // CP-2: đã apply trước đó
		p.noteRouted(pos, 0)
		return nil
	}
	// A GTID transaction already routed in this run: go-mysql's automatic reconnect resyncs from a set that
	// lacks the last delivered transaction and the server sends it again. Applying the copy would insert a
	// keyless row twice (or re-run a DDL).
	if p.routedBefore(pos) {
		txntrace.Put(txntrace.Skipped, pos.LSN, t.XID, 0, 2, 0)
		p.log.Warn("skipping a transaction the source sent again after a reconnect", "gtid", pos.GTID)
		return nil
	}
	archiveCheck, err := p.archiveIdentityChecker(t, false)
	if err != nil {
		return fmt.Errorf("validate archive identity before routing: %w", err)
	}
	if t.DDL != "" {
		// P1–P2 (02 §12): DDL trên bảng thuộc pipeline (kể cả bảng MỚI khớp bộ lọc do CREATE/RENAME)
		// chỉ đi tiếp khi schema ở target đã khớp source; nếu không thì dừng schema_change_pending.
		if err := p.handleDDL(ctx, t); err != nil {
			return err
		}
	}

	if t.DDL != "" {
		archiveCheck, err = p.archiveIdentityChecker(t, false)
		if err != nil {
			return fmt.Errorf("validate archive identity after DDL: %w", err)
		}
	}
	out := &model.Txn{SourcePos: pos, SourceTS: t.SourceTS}
	handedOff := false
	defer func() {
		// Chỉ file output do router tạo mới được xóa khi Admit/Persist thất bại.
		if !handedOff && out.SpillOwned && out.SpillPath != "" {
			_ = os.Remove(out.SpillPath)
		}
	}()
	// rereadTables: bảng vừa có khóa được đánh dấu đọc lại (UPDATE đổi PK mà cột TOAST không đổi, 02 §8);
	// plan của chúng phải được lưu bền TRƯỚC khi Txn này được Admit (xem snapshot/toast_pk.go).
	var rereadTables map[model.TableID]bool
	lane := false // Txn chạm bảng LaneTable (relaxed, source PG): đi làn tuần tự
	keep := func(rc *model.RowChange, emit func(model.RowChange) error) error {
		if err := archiveCheck(rc); err != nil {
			return err
		}
		if p.table(rc.Table) == nil {
			// Partition lá của một bảng thuộc pipeline (publication không publish_via_partition_root):
			// bỏ qua là mất row âm thầm — dừng (review R02, pg_partition.go).
			if root, ok, err := p.leafOfPipelineTable(ctx, rc.Table); err != nil {
				return err
			} else if ok {
				return exitcode.New(exitcode.ErrBinlogConfigInvalid, exitcode.Rejected, fmt.Sprintf(
					"change at %s on partition %s of replicated table %s: the publication must use publish_via_partition_root = true "+
						"(ALTER PUBLICATION ... SET (publish_via_partition_root = true)), otherwise these rows are lost",
					pos, rc.Table, root), nil)
			}
			return nil // ngoài pipeline (bộ lọc, hoặc chưa snapshot add)
		}
		parts := []*model.RowChange{rc}
		if p.beforeRegister(rc.Table) {
			// Bảng chờ snapshot mà range chưa được đăng ký (source PG và MySQL, review N10): xem keepBeforeRegister.
			var err error
			if parts, err = p.keepBeforeRegisterXID(rc, pos, t.XID); err != nil {
				return err
			}
		} else if p.snap.Manager.IsRegistered(rc.Table) {
			results := []snapshot.StreamActionResult(nil)
			if len(rc.OldKey) > 0 && snapshot.HasUnchanged(rc) {
				// UPDATE đổi PK mà cột TOAST không đổi: không gộp, không point read (02 §8, toast_pk.go).
				var reread bool
				results, reread = p.snap.Manager.HandleToastPKChangeXID(rc, pos, t.XID, time.Now())
				if reread {
					if rereadTables == nil {
						rereadTables = map[model.TableID]bool{}
					}
					rereadTables[rc.Table] = true
				}
			} else {
				results = p.snap.Manager.HandleStreamEventWithPKSplitXID(rc, pos, t.XID)
			}
			parts = parts[:0]
			for _, r := range results {
				switch r.Action {
				case snapshot.ActionApply:
					parts = append(parts, r.Event)
				case snapshot.ActionReject:
					return fmt.Errorf("snapshot range-state cannot place key %v of %s", r.Event.Key, rc.Table)
				}
			}
		}
		meta := p.table(rc.Table)
		if p.laneOn && meta != nil && meta.LaneTable && len(parts) > 0 {
			lane = true
		}
		var keyCodec *snapshot.PKCodec // PK tổng quát: khóa đã chạm lưu theo khóa mã hóa (việc C)
		if meta != nil && !meta.PKNumeric {
			keyCodec = meta.PKCodec
		}
		for _, part := range parts {
			if meta != nil && meta.Keyless {
				p.touched.addKeyless(rc.Table)
			} else {
				p.touched.addKey(rc.Table, part.Key, keyCodec)
				if len(part.OldKey) > 0 {
					p.touched.addKey(rc.Table, part.OldKey, keyCodec)
				}
			}
			cascade := &p.cascade
			if p.dstEngine == model.EnginePG {
				cascade = &p.pgCascade
			}
			if part.Op != model.OpInsert && cascade.parents[rc.Table] {
				for child := range cascade.children {
					if p.dstEngine == model.EnginePG && !p.state.IsDone(child.String()) {
						return cascadeConfigError(fmt.Sprintf("cannot apply a cascading change on %s while %s is still being snapshotted; bootstrap from a consistent seed or pause cascading writes during the initial copy", rc.Table, child))
					}
					p.touched.addUntrackedChanges(child)
				}
			}
			c := *part
			if p.conv != nil {
				// MySQL→PG: giá trị đổi sang dạng PG (02 §8) sau range-state (range dùng khóa gốc).
				if err := p.conv.row(rc.Table, &c, meta.PK); err != nil {
					return exitcode.New(exitcode.ErrTypeUnmappable, exitcode.Rejected, err.Error(), err)
				}
			}
			c.Cols = dropTargetGenerated(c.Cols, meta.TargetGenerated)
			op := c.Op
			c.Table = p.filter.Target(c.Table)
			for i := range c.ForeignKeys {
				c.ForeignKeys[i].ParentTable = p.filter.Target(c.ForeignKeys[i].ParentTable)
			}
			if err := emit(c); err != nil {
				return err
			}
			out.TableOps.Add(rc.Table, op)
		}
		return nil
	}

	if t.IsSpilled() {
		// File spool prefetch là dữ liệu bền được mượn, không đặt output tạm cạnh nó:
		// cleanup prefetch chỉ sau khi mọi Txn đã được apply (CP-1/2, SD-1).
		dir := p.runtimeSpillDir
		if dir == "" && p.cfg != nil && p.cfg.Resources.Spool.Path != "" {
			dir = filepath.Join(p.cfg.Resources.Spool.Path, "spill")
		}
		if dir == "" {
			dir = os.TempDir()
		}
		f, err := os.CreateTemp(dir, "strand-routed-*.spill")
		if err != nil {
			return err
		}
		sw := model.NewSpillWriter(f)
		tables := map[model.TableID]bool{}
		var n int64
		// Gom writeset (chỉ hash khóa) ngay khi chép row đã định tuyến: Txn tràn đĩa ≤ table_level_threshold
		// khóa/bảng vẫn có phụ thuộc cấp row (02 §6) — tràn đĩa chỉ là chuyện RAM của payload. Khóa tính
		// trên row sau định tuyến (bảng target, giá trị đã đổi) đúng như Txn trong RAM. strict (Serial)
		// không dựng DAG nên không gom.
		var ws *model.WritesetCollector
		if scfg := p.sched.Config(); !scfg.Serial {
			ws = model.NewWritesetCollector(scfg.TableLevelThreshold, scfg.WritesetBudget)
		}
		err = t.ForEachRow(func(rc *model.RowChange) error {
			return keep(rc, func(c model.RowChange) error {
				n++
				tables[c.Table] = true
				for _, fk := range c.ForeignKeys {
					tables[fk.ParentTable] = true
				}
				ws.Add(&c)
				return sw.Write(&c)
			})
		})
		if err == nil {
			err = sw.Flush()
		}
		if cerr := f.Close(); err == nil {
			err = cerr
		}
		// Release the input before potentially blocking on admission of the output.
		if ownedInput != "" && os.Remove(ownedInput) == nil {
			ownedInput = ""
		}
		if err != nil {
			_ = os.Remove(f.Name())
			return err
		}
		if n == 0 {
			_ = os.Remove(f.Name())
		} else {
			out.SpillPath, out.RowCount = f.Name(), n
			out.SpillOwned = true
			out.SpillWriteset = ws.Writeset()
			for tid := range tables {
				out.SpilledTables = append(out.SpilledTables, tid)
			}
		}
	} else {
		for i := range t.Rows {
			if err := keep(&t.Rows[i], func(c model.RowChange) error {
				out.Rows = append(out.Rows, c)
				return nil
			}); err != nil {
				return err
			}
		}
	}
	out.Bytes = t.Bytes
	out.Lane = lane

	// Nghĩa vụ đọc lại phải bền trước khi Txn có thể commit ở target (checkpoint vượt Txn).
	for tid := range rereadTables {
		if err := p.snap.PersistReread(tid); err != nil {
			return fmt.Errorf("persist re-read keys of %s: %w", tid, err)
		}
	}

	// Txn rỗng sau khi lọc (bảng ngoài pipeline, DDL ngoài pipeline, event bị range-state bỏ)
	// vẫn đi qua scheduler để GTID của nó được ghi vào tập đã apply: không sinh holes vĩnh viễn.
	if err := p.sched.Admit(ctx, out); err != nil {
		return err
	}
	handedOff = true
	p.admitted.Store(out.Seq())
	txntrace.Put(txntrace.Routed, pos.LSN, t.XID, out.Seq(), t.TotalRows(), out.TotalRows())
	if t.SourceTS > 0 {
		p.lastRoutedTS.Store(t.SourceTS)
	}
	p.markSeen(pos)
	p.noteRouted(pos, out.Seq())
	return nil
}

// skipEmptyPGTxn: Txn PG rỗng (không row, không DDL) không cần đi qua scheduler — relaxed vẫn dời
// được lwd qua nó vì compactor xác nhận định kỳ tới lsnTracker.point (vouchGlobal). Riêng strict:
// row toàn cục chỉ được ghi cùng commit của một batch, nên watermark (logical decoding message
// không transactional, XID = 0 — của snapshot logic hoặc marker fence của promote) phải đi qua
// scheduler như một Txn rỗng thì lwd bền vững mới tới được nó khi source đã ngừng ghi. Txn rỗng có
// XID (transaction không chạm bảng nào của publication) vẫn bị bỏ qua để không ghi target vô ích.
func skipEmptyPGTxn(strict bool, t *model.Txn) bool {
	// Txn MySQL (GTID hoặc vị trí binlog) không bao giờ bị bỏ ở đây: Txn rỗng sau lọc vẫn phải đi qua
	// scheduler để vị trí của nó vào tập đã apply (CP-1/CP-2).
	if t.TotalRows() != 0 || t.DDL != "" || t.SourcePos.GTID != "" || t.SourcePos.IsBinlogPos() {
		return false
	}
	return !(strict && t.SourcePos.Engine == model.EnginePG && t.XID == 0)
}

// noteRouted báo bộ theo dõi LSN (chỉ source PG) rằng router đã xử lý xong Txn pos.
func (p *Pipeline) noteRouted(pos model.Pos, seq uint64) {
	if p.posMode && pos.IsBinlogPos() {
		p.lsns.routedPos(p.curEnd, p.curStart, seq)
		// Điểm hẹn của snapshot (rendezvousPos) chờ lsns.seen; markSeen broadcast TRƯỚC khi seen cập nhật.
		p.seenMu.Lock()
		p.seenCond.Broadcast()
		p.seenMu.Unlock()
		return
	}
	if p.lsns != nil && pos.Engine == model.EnginePG {
		p.lsns.routed(pos.LSN, seq)
		// Điểm hẹn của snapshot PG chờ LSN router đã xử lý (rendezvousPG).
		p.seenMu.Lock()
		p.seenCond.Broadcast()
		p.seenMu.Unlock()
	}
}

func (p *Pipeline) waitIfPaused(ctx context.Context) {
	// Hủy ctx (SIGTERM lúc đang pause) phải đánh thức cond, không thì router kẹt và shutdown treo
	// ở <-routerDone (review R11).
	stop := context.AfterFunc(ctx, func() {
		p.pauseMu.Lock()
		p.pauseCond.Broadcast()
		p.pauseMu.Unlock()
	})
	defer stop()
	p.pauseMu.Lock()
	for p.paused.Load() && ctx.Err() == nil && p.failed() == nil {
		p.pauseCond.Wait()
	}
	p.pauseMu.Unlock()
}

// drainPrefetch đưa các Txn trong spool prefetch vào router; khi chúng đã apply hết ở target,
// spool được xóa.
func (p *Pipeline) drainPrefetch(ctx context.Context, out chan<- *model.Txn) error {
	it, err := p.prefetch.Iter(ctx, model.Pos{})
	if err != nil {
		return err
	}
	// drainPrefetch là nguồn duy nhất của router trước khi stream trực tiếp bắt đầu: mốc routed lúc
	// này + n = mọi Txn prefetch đã qua router (review R03).
	base := p.routed.Load()
	n := 0
	for {
		t, err := it.Next(ctx)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			it.Close()
			return fmt.Errorf("read prefetch spool: %w", err)
		}
		if p.applied0 == nil || !p.applied0.Contains(t.SourcePos) {
			if _, err := p.archiveIdentityChecker(t, true); err != nil {
				it.Close()
				return fmt.Errorf("validate prefetch replay identity: %w", err)
			}
		}
		if !p.sendToRouter(ctx, out, t) {
			it.Close()
			return nil
		}
		n++
	}
	it.Close()
	p.log.Info("prefetch spool replayed; switching to live stream", "transactions", n)
	go func() {
		if !p.waitPrefetchApplied(ctx, base+uint64(n), p.sched.Lwd, 100*time.Millisecond) {
			return
		}
		if err := discardPrefetch(ctx, p.prefetch, p.prefetchDir); err != nil {
			p.log.Warn("prefetch spool applied but not fully removed", "error", err)
		} else {
			p.log.Info("prefetch spool applied and removed")
		}
	}()
	return nil
}

// removeStaleSpills deletes the assembler and router spill files (strand-txn-*, strand-routed-*) left in
// dir by an earlier run.
func removeStaleSpills(dir string, log *slog.Logger) {
	for _, pattern := range []string{"strand-txn-*.spill", "strand-routed-*.spill"} {
		old, _ := filepath.Glob(filepath.Join(dir, pattern))
		for _, f := range old {
			if err := os.Remove(f); err != nil && !os.IsNotExist(err) {
				log.Warn("could not remove a spill file of an earlier run", "file", f, "error", err)
			}
		}
	}
}

// discardPrefetch removes an applied prefetch spool: its objects in the overflow bucket, then the local
// directory. Removing only the directory left the bucket objects behind for good.
func discardPrefetch(ctx context.Context, sp *spool.PebbleSpool, dir string) error {
	berr := sp.DeleteBucketObjects(ctx)
	if berr != nil {
		berr = fmt.Errorf("delete the prefetch objects in the overflow bucket: %w", berr)
	}
	_ = sp.Close()
	return errors.Join(berr, os.RemoveAll(dir))
}

// waitPrefetchApplied chờ đến khi xóa được spool prefetch (review R03): trước hết mọi Txn prefetch
// phải đã qua router (routed >= target) — Txn còn trong channel hay router đã nhận nhưng chưa Admit
// thì admitted chưa tính, Lwd == admitted vẫn có thể đúng trong khi SpillPath của chúng nằm trong
// prefetchDir. Sau đó mới chốt admitted và chờ Lwd đạt mốc đó. Trả false khi ctx hủy / pipeline lỗi.
func (p *Pipeline) waitPrefetchApplied(ctx context.Context, target uint64, lwd func() uint64, tick time.Duration) bool {
	for p.routed.Load() < target {
		if ctx.Err() != nil || p.failed() != nil {
			return false
		}
		time.Sleep(tick)
	}
	mark := p.admitted.Load()
	for lwd() < mark {
		if ctx.Err() != nil || p.failed() != nil {
			return false
		}
		time.Sleep(tick)
	}
	return ctx.Err() == nil && p.failed() == nil
}

// drain chờ mọi Txn đã Admit được commit ở target (hoặc hết timeout / lỗi).
func (p *Pipeline) drain(timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for {
		if p.sched.Err() != nil || p.failed() != nil {
			return false
		}
		if p.sched.Lwd() >= p.admitted.Load() {
			return true
		}
		if time.Now().After(deadline) {
			p.log.Warn("drain timed out", "lwd", p.sched.Lwd(), "admitted", p.admitted.Load())
			return false
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// ---------------------------------------------------------------------------
// Worker
// ---------------------------------------------------------------------------

// batchLimits: giới hạn gom batch của writer (target.batch).
func (p *Pipeline) batchLimits() batchLimits {
	lim := batchLimits{maxRows: int64(p.cfg.Target.Batch.MaxRows), strict: p.strict,
		maxBytes: int64(parseBytes(p.cfg.Target.Batch.MaxBytes)), maxWait: durationOr(p.cfg.Target.Batch.MaxWait, 0)}
	if lim.maxRows <= 0 {
		lim.maxRows = 2000
	}
	if lim.maxBytes <= 0 {
		lim.maxBytes = 4 << 20 // 4 MiB (02 §10)
	}
	return lim
}

func (p *Pipeline) worker(ctx context.Context, id int, w batchWriter) {
	lim := p.batchLimits()
	if !p.strict {
		// Relaxed: batch kéo theo chuỗi Txn phụ thuộc vào nó (row nóng, G2-11) — xem TakeChained.
		lim.chain = p.sched.TakeChained
	}
	var mine checkpoint.AppliedSet = checkpoint.NewMySQLAppliedSet()
	if p.srcEngine == model.EnginePG {
		mine = checkpoint.NewPGAppliedSet(0)
	}
	if p.posMode {
		mine = checkpoint.NewMySQLPosAppliedSet(p.binlogBase, 0)
	}
	var stash *model.Txn // strict: Txn lấy ra nhưng không liền seq với batch, xử lý ở lượt sau
	for {
		var first *model.Txn
		if stash != nil {
			first, stash = stash, nil
		} else {
			select {
			case <-ctx.Done():
				return
			case first = <-p.readyCh:
			}
		}
		if first == nil {
			return
		}
		if txntrace.On {
			txntrace.Put(txntrace.GatherStart, 0, 0, first.Seq(), 0, 0)
		}
		batch, rows, next := gatherBatch(ctx, first, p.readyCh, lim)
		if txntrace.On {
			txntrace.Put(txntrace.GatherEnd, 0, 0, first.Seq(), int64(len(batch)), 0)
		}
		stash = next
		if p.strict {
			if !p.applyStrict(ctx, id, w, batch, rows) {
				return
			}
			continue
		}
		if !p.applyRelaxed(ctx, id, w, batch, rows, &mine) {
			return
		}
	}
}

// applyStrict ghi một batch strict (row toàn cục trong transaction commit, theo lượt seq) và hoàn tất nó.
// Trả false nếu worker phải dừng.
func (p *Pipeline) applyStrict(ctx context.Context, id int, w batchWriter, batch []*model.Txn, rows int64) bool {
	return p.applyStrictWith(ctx, id, w, batch, rows, nil)
}

// applyStrictWith như applyStrict; onApplied (strict song song) được gọi khi dữ liệu đã ghi xong, trước
// khi chờ lượt commit.
func (p *Pipeline) applyStrictWith(ctx context.Context, id int, w batchWriter, batch []*model.Txn, rows int64, onApplied func()) bool {
	global := writer.DeltaRow{Global: func() (string, error) {
		// Gọi sau khi đến lượt commit: mọi batch có seq nhỏ hơn đã commit vào row toàn cục.
		return p.strictGlobal(batch)
	}, OnApplied: onApplied}
	var st writer.ApplyStats
	global.Stats = &st
	start := time.Now()
	err := w.ApplyBatch(ctx, batch, global)
	for attempt := 1; err != nil && isRetryable(err) && attempt < 20 && ctx.Err() == nil; attempt++ {
		time.Sleep(time.Duration(attempt*attempt) * 5 * time.Millisecond)
		err = w.ApplyBatch(ctx, batch, global)
	}
	if err == nil {
		p.observeApply(start, &st)
	}
	if err == nil && p.srcEngine == model.EnginePG {
		// Row toàn cục vừa commit: lwd của nó là lwd bền vững cho slot.
		p.strictMu.Lock()
		p.strictDurable.Store(p.strictApplied.Lwd().LSN)
		p.strictMu.Unlock()
	}
	return p.finishBatch(ctx, id, batch, rows, err)
}

// applyRelaxed apply một batch ở relaxed: thêm vào tập đã apply của worker (mine), ghi row delta cùng
// transaction dữ liệu, thử lại khi deadlock; source PG vi phạm unique → apply lại từng Txn theo seq
// (applyInSeqOrder). Trả false nếu worker phải dừng.
func (p *Pipeline) applyRelaxed(ctx context.Context, id int, w batchWriter, batch []*model.Txn, rows int64, mine *checkpoint.AppliedSet) bool {
	var prev checkpoint.AppliedSet
	if p.srcEngine == model.EnginePG {
		prev = (*mine).Clone() // để apply lại theo seq nếu batch vi phạm unique (applyInSeqOrder)
	}
	for _, t := range batch {
		if err := checkpoint.CheckAdd(*mine, t.SourcePos); err != nil {
			return p.finishBatch(ctx, id, batch, rows, exitcode.New(exitcode.ErrLogGap, exitcode.DataError, "relaxed checkpoint: "+err.Error(), err))
		}
	}
	for _, t := range batch {
		(*mine).Add(t.SourcePos)
	}
	delta, err := p.deltaFor(ctx, *mine)
	if err == nil {
		// Deadlock / lock wait timeout ở target: cả transaction (dữ liệu + row delta) đã
		// rollback, nên apply lại là an toàn (04 §4 "Khóa phía target: retry").
		var st writer.ApplyStats
		start := time.Now()
		for attempt := 1; ; attempt++ {
			err = w.ApplyBatch(ctx, batch, writer.DeltaRow{Applied: delta, Stats: &st})
			if err == nil || !isRetryable(err) || attempt >= 20 || ctx.Err() != nil {
				break
			}
			time.Sleep(time.Duration(attempt*attempt) * 5 * time.Millisecond)
		}
		if err == nil {
			p.observeApply(start, &st)
		}
	}
	if err != nil && p.srcEngine == model.EnginePG && writer.IsPGUniqueViolation(err) && ctx.Err() == nil {
		// Batch đã rollback. Xem applyInSeqOrder: apply lại từng Txn theo seq.
		p.reorderRetry.Add(1)
		*mine = prev
		return p.applyInSeqOrder(ctx, id, w, batch, *mine)
	}
	return p.finishBatch(ctx, id, batch, rows, err)
}

// laneWorker (relaxed, source PG): apply Txn làn tuần tự đúng thứ tự Admit, gom chuỗi Txn liên tiếp đã
// sẵn sàng vào một transaction (group commit, như strict) — thứ tự source giữa các Txn chạm bảng có
// ràng buộc duy nhất mà writeset không thấy giá trị cũ (model.Txn.Lane), mà không trả giá một commit
// cho mỗi Txn. Txn làn khác vẫn ghi song song ở các worker thường.
func (p *Pipeline) laneWorker(ctx context.Context, id int, w batchWriter) {
	maxRows := int64(p.cfg.Target.Batch.MaxRows)
	if maxRows <= 0 {
		maxRows = 2000
	}
	var mine checkpoint.AppliedSet = checkpoint.NewPGAppliedSet(0)
	for {
		batch := p.sched.NextLaneBatch(ctx, 256, maxRows)
		if batch == nil {
			return
		}
		var rows int64
		for _, t := range batch {
			rows += t.TotalRows()
		}
		if !p.applyRelaxed(ctx, id, w, batch, rows, &mine) {
			return
		}
	}
}

// applyInSeqOrder (relaxed, source PG): pgoutput không gửi giá trị cũ của cột UNIQUE ngoài PK
// (trừ REPLICA IDENTITY FULL), nên writeset không thấy xung đột kiểu "T1 giải phóng giá trị X,
// T2 sau đó chiếm X" và có thể apply T2 trước T1 → unique_violation ở target. Lỗi này chỉ là
// tạm thời: apply lại từng Txn theo seq, Txn nào vẫn vi phạm thì chờ mọi Txn có seq nhỏ hơn commit
// xong (target khi đó đúng bằng trạng thái source ngay trước Txn) rồi thử lại. Ghi theo PK không bao
// giờ bị ảnh hưởng (writeset theo PK vẫn đúng), vi phạm unique luôn là lỗi chứ không im lặng, nên
// thứ tự apply khác không thể cho trạng thái cuối khác. Trả false nếu worker phải dừng.
func (p *Pipeline) applyInSeqOrder(ctx context.Context, id int, w batchWriter, batch []*model.Txn, mine checkpoint.AppliedSet) bool {
	ordered := append([]*model.Txn(nil), batch...)
	sort.Slice(ordered, func(i, j int) bool { return ordered[i].Seq() < ordered[j].Seq() })
	for _, t := range ordered {
		one := []*model.Txn{t}
		var err error
	retry:
		for attempt := 1; ; attempt++ {
			m := mine.Clone()
			m.Add(t.SourcePos)
			var delta string
			if delta, err = p.deltaFor(ctx, m); err == nil {
				if err = w.ApplyBatch(ctx, one, writer.DeltaRow{Applied: delta}); err == nil {
					mine.Add(t.SourcePos)
					break
				}
			}
			if attempt >= 100 || ctx.Err() != nil {
				break
			}
			if attempt == 1 || attempt%10 == 0 {
				// Không im lặng khi Txn không apply được trong thời gian dài: chờ seq nhỏ hơn chỉ giải
				// được vi phạm do Txn TRƯỚC gây ra.
				p.log.Warn("transaction still failing after re-apply in source order",
					"seq", t.Seq(), "pos", t.SourcePos.String(), "attempt", attempt,
					"lwd", p.sched.Lwd(), "admitted", p.admitted.Load(), "error", err.Error())
			}
			switch {
			case writer.IsPGUniqueViolation(err):
				p.waitLwd(ctx, t.Seq()-1, 2*time.Second)
			case isRetryable(err):
				time.Sleep(time.Duration(min(attempt, 20)*min(attempt, 20)) * 5 * time.Millisecond)
			default:
				break retry
			}
		}
		if !p.finishBatch(ctx, id, one, t.TotalRows(), err) {
			return false
		}
	}
	return true
}

// waitLwd chờ tới khi mọi seq ≤ seq đã commit ở target (hoặc hết timeout / pipeline dừng).
func (p *Pipeline) waitLwd(ctx context.Context, seq uint64, timeout time.Duration) {
	deadline := time.Now().Add(timeout)
	for p.sched.Lwd() < seq && time.Now().Before(deadline) && ctx.Err() == nil && p.failed() == nil {
		time.Sleep(2 * time.Millisecond)
	}
}

// strictGlobal thêm batch b vào row toàn cục của strict và trả chuỗi applied mới. Source PG: mọi Txn
// có seq ≤ seq cuối của b đã commit hoặc commit cùng transaction này, nên mốc được xác nhận tới đó.
// Không tính được mốc (chế độ vị trí binlog) thì trả lỗi exit 5: transaction của batch rollback, checkpoint
// cũ được giữ và pipeline dừng với mã phân loại (panic trước đây thoát mã 2 của Go runtime, bị hiểu là lỗi
// cấu hình).
func (p *Pipeline) strictGlobal(b []*model.Txn) (string, error) {
	p.strictMu.Lock()
	defer p.strictMu.Unlock()
	for _, t := range b {
		if err := checkpoint.CheckAdd(p.strictApplied, t.SourcePos); err != nil {
			return "", exitcode.New(exitcode.ErrLogGap, exitcode.DataError, "strict checkpoint: "+err.Error(), err)
		}
	}
	for _, t := range b {
		p.strictApplied.Add(t.SourcePos)
	}
	if s, ok := p.strictApplied.(*checkpoint.MySQLPosAppliedSet); ok && len(b) > 0 {
		// Chế độ vị trí binlog, như PG: strict commit đúng thứ tự seq = thứ tự binlog, nên khi batch này
		// commit thì mọi Txn kết thúc ≤ vị trí kết thúc của Txn cuối batch đã commit hoặc đã bỏ (đã apply).
		// Mốc = max(pointPos, kết thúc Txn cuối): cả hai là ranh giới event (pointPos: bắt đầu Txn kế
		// tiếp; kết thúc Txn cuối: ranh giới Txn). Không chờ router ghi nhận Txn cuối vào tracker (xem
		// chú thích ở nhánh PG): nếu batch commit trước đó, point chưa thấy nó.
		last := b[len(b)-1]
		v := p.lsns.pointPos(last.Seq())
		if k, err := checkpoint.KeyOfPos(p.binlogBase, last.SourcePos); err == nil && k > v {
			v = k
		} else if err != nil { // router đã kiểm tên gốc; không được ghi checkpoint sai
			return "", exitcode.New(exitcode.ErrLogGap, exitcode.DataError, "strict checkpoint: "+err.Error(), err)
		}
		if err := s.Vouch(v, nil); err != nil {
			return "", exitcode.New(exitcode.ErrLogGap, exitcode.DataError, "strict checkpoint: "+err.Error(), err)
		}
	}
	if s, ok := p.strictApplied.(*checkpoint.PGAppliedSet); ok && len(b) > 0 {
		last := b[len(b)-1]
		v := p.lsns.point(last.Seq())
		// Strict commit đúng thứ tự seq, và seq tăng theo commit LSN: khi batch này commit thì mọi Txn
		// có LSN ≤ LSN của Txn cuối batch đã commit (Txn bị router bỏ qua thì đã apply / rỗng). Không chờ
		// router kịp ghi nhận Txn cuối vào lsnTracker (noteRouted chạy SAU Admit): nếu batch commit trước
		// đó, point chưa thấy nó và mốc dừng lại — với watermark/marker cuối cùng khi source đã ngừng
		// ghi, lwd bền vững sẽ không bao giờ tới được nó (promote bước 3).
		if l := last.SourcePos.LSN; l > v {
			v = l
		}
		s.Vouch(v, nil)
	}
	return p.strictApplied.(fmt.Stringer).String(), nil
}

// observeApply ghi số liệu của một batch đã commit: thời gian từ lần thử đầu tới commit, số row, thời
// gian COMMIT, số câu lệnh và byte ước lượng gửi xuống target.
func (p *Pipeline) observeApply(start time.Time, st *writer.ApplyStats) {
	m := p.metrics
	if m == nil {
		return
	}
	m.ApplyBatchDuration.WithLabelValues(p.id).Observe(time.Since(start).Seconds())
	m.ApplyBatchRows.WithLabelValues(p.id).Observe(float64(st.Rows))
	m.TargetCommitDuration.WithLabelValues(p.id).Observe(st.Commit.Seconds())
	m.TargetStatementsTotal.WithLabelValues(p.id).Add(float64(st.Statements))
	m.TargetWriteBytesTotal.WithLabelValues(p.id).Add(float64(st.Bytes))
}

// finishBatch báo kết quả batch cho scheduler; false nếu worker phải dừng.
func (p *Pipeline) finishBatch(ctx context.Context, id int, batch []*model.Txn, rows int64, err error) bool {
	if err != nil {
		for _, t := range batch {
			p.sched.Done(t.Seq(), err)
		}
		if ctx.Err() == nil {
			var te *writer.ToastRowMissingError
			if errors.As(err, &te) {
				// 02 §8: partial UPDATE (TOAST) mà row không có ở target. Không dựng lại được row nên
				// pipeline dừng với verify_mismatch (exit 5) và chỉ ra range cần verify/sửa.
				src := te.Table
				if s, ok := p.sourceOf(te.Table); ok {
					src = s
				}
				p.metrics.VerifyMismatchTotal.WithLabelValues(p.id, src.String()).Inc()
				p.log.Error("toast row missing at target: verify and repair this key, then restart",
					"code", exitcode.ErrVerifyMismatch, "table", src.String(), "key", fmt.Sprint(te.Key),
					"hint", fmt.Sprintf("strand verify --mode full --table %s --repair fix", src))
			}
			var rn *writer.RowsNotWrittenError
			if errors.As(err, &rn) {
				// F11: batch đã rollback trước commit (cùng row delta), không Txn nào được đánh dấu đã apply.
				p.metrics.RowsNotWrittenTotal.WithLabelValues(p.id).Inc()
				p.log.Error("rows routed but not written", "worker", id, "routed", rn.Routed, "handed", rn.Handed,
					"written", rn.Written, "seqs", fmt.Sprint(rn.Seqs), "positions", strings.Join(rn.Positions, ","))
			}
			p.fail(fmt.Errorf("worker %d: %w", id, err))
		}
		return false
	}
	bid := txntrace.NextBatch()
	for _, t := range batch {
		txntrace.Put(txntrace.Done, t.SourcePos.LSN, 0, t.Seq(), int64(id), bid)
		p.sched.Done(t.Seq(), nil)
		if t.IsSpilled() && t.SpillOwned {
			_ = os.Remove(t.SpillPath)
		}
		if t.SourceTS > 0 {
			p.lastSourceTS.Store(t.SourceTS)
		}
	}
	p.activity.record(batch, time.Now(), p.metrics, p.id)
	p.appliedTxns.Add(int64(len(batch)))
	p.appliedRows.Add(rows)
	p.metrics.ApplyTxnTotal.WithLabelValues(p.id).Add(float64(len(batch)))
	p.metrics.ApplyRowsTotal.WithLabelValues(p.id).Add(float64(rows))
	p.health.RecordProgress()
	return true
}

// deltaFor cắt khỏi tập của worker phần đã có trong row toàn cục (design §1, bước 3 của
// compaction) và bảo đảm row delta ≤ 64 KB (CP-4).
func (p *Pipeline) deltaFor(ctx context.Context, mine checkpoint.AppliedSet) (string, error) {
	trim := func() {
		checkpoint.SubtractApplied(mine, p.comp.LastGlobal())
	}
	trim()
	s := mine.(fmt.Stringer).String()
	if len(s) <= checkpoint.MaxDeltaBytes {
		return s, nil
	}
	if err := p.comp.Compact(ctx); err != nil {
		return "", fmt.Errorf("sync compaction: %w", err)
	}
	trim()
	s = mine.(fmt.Stringer).String()
	if len(s) > checkpoint.MaxDeltaBytes {
		return "", checkpoint.ErrDeltaExceededLimit
	}
	return s, nil
}

// ---------------------------------------------------------------------------
// Snapshot (chế độ A và snapshot add)
// ---------------------------------------------------------------------------

// rendezvous chờ router đã xử lý mọi GTID trong high watermark.
func (p *Pipeline) rendezvous(ctx context.Context, high checkpoint.AppliedSet) error {
	if p.posMode {
		return p.rendezvousPos(ctx, high)
	}
	if hs, ok := high.(*checkpoint.PGAppliedSet); ok {
		return p.rendezvousPG(ctx, hs.Lwd().LSN)
	}
	h, ok := high.(*checkpoint.MySQLAppliedSet)
	if !ok {
		return fmt.Errorf("unexpected high watermark type %T", high)
	}
	stop := context.AfterFunc(ctx, func() {
		p.seenMu.Lock()
		p.seenCond.Broadcast()
		p.seenMu.Unlock()
	})
	defer stop()
	p.seenMu.Lock()
	defer p.seenMu.Unlock()
	seen, ok := p.seen.(*checkpoint.MySQLAppliedSet)
	if !ok {
		return fmt.Errorf("snapshot rendezvous needs a MySQL source")
	}
	for !h.IsSubsetOf(seen) {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err := p.failed(); err != nil {
			return err
		}
		p.seenCond.Wait()
	}
	return nil
}

// readStart: lúc bắt đầu đọc chunk vừa xong. Thời gian đọc + flush đã trôi qua được trừ vào khoảng giãn
// (tốc độ đọc nguồn trung bình = chi phí / R tính từ lúc đọc), thay vì chờ trọn chi phí/R SAU flush — cách
// cũ làm tốc độ đọc thực tế thấp hơn R đã cấu hình (vd. soft 500 mà chỉ ~350 token/s khi flush ~2 s).
// readStart rỗng: tính từ bây giờ (hành vi cũ).
func (p *Pipeline) pace(ctx context.Context, chunkBytes int64, readStart time.Time) error {
	return p.paceTable(ctx, model.TableID{}, chunkBytes, readStart)
}

// paceTable: pace của một chunk của bảng table (snapshot.MySQLSnapshotter.Pace). Mọi bảng chạy song song
// cùng qua paceGate và cùng chia token bucket snapBucket: tổng tốc độ đọc nguồn vẫn ≤ R.
func (p *Pipeline) paceTable(ctx context.Context, table model.TableID, chunkBytes int64, readStart time.Time) error {
	p.snapPacing.Add(1)
	defer p.snapPacing.Add(-1)
	if err := p.paceGate(ctx); err != nil {
		return err
	}
	// Chi phí chunk ước lượng (trang 16 KiB) chia cho tốc độ background R (token/giây), qua token bucket
	// chung: nhiều reader song song cùng chia một R.
	rate := p.backgroundRate()
	if rate <= 0 {
		return nil
	}
	avgRow, chunkRows := p.curAvgRow.Load(), p.snapChunkRows.Load()
	if r := p.snapRunOf(table); r != nil {
		avgRow, chunkRows = r.avgRow.Load(), r.chunkRows.Load()
	}
	cost := chunkReadPages(chunkBytes, avgRow, chunkRows)
	now := time.Now()
	if readStart.IsZero() || readStart.After(now) {
		readStart = now
	}
	wait := p.snapBucket.reserve(readStart, now, time.Duration(cost/rate*float64(time.Second)))
	if wait > 0 {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(wait):
		}
	}
	// Nếu `pause --snapshot` được bật trong lúc đang ngủ giãn nhịp giữa hai chunk, chờ tiếp.
	for p.snapPaused.Load() {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(p.govTick):
		}
	}
	return nil
}

// paceGate chờ tới khi background được chạy: không `pause --snapshot`, breaker đóng, trong
// bootstrap.logical.windows và governor cho background chạy. bootstrap_retention_risk bỏ qua windows và
// việc governor dừng background (để snapshot không tự khóa chết, 02 §7), nhưng không bỏ qua breaker
// hay pause, và KHÔNG bỏ qua giãn nhịp: trước đây nhánh này trả về ngay trước bước giãn nhịp, nên
// snapshot chạy không giới hạn — vượt cả hard limit ("tăng ưu tiên … vẫn trong hard limit").
func (p *Pipeline) paceGate(ctx context.Context) error {
	gated := false
	defer func() {
		if gated {
			p.snapGated.Add(-1)
		}
	}()
	for {
		// Lệnh `pause --snapshot` dừng riêng snapshot, thắng cả nhánh retentionRisk.
		if !p.snapPaused.Load() {
			breaker := p.govAlgo != "static" && p.gov.BreakerOpen()
			// Breaker luôn thắng: background dừng (02 §7).
			risk := p.retentionRisk.Load()
			windowOK := risk || inWindows(p.cfg.Bootstrap.Logical.Windows, time.Now())
			running := risk || p.govAlgo == "static" || p.gov.BackgroundRunning()
			if windowOK && running && !breaker {
				return nil
			}
		}
		if !gated {
			gated = true
			p.snapGated.Add(1)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(p.govTick):
		}
	}
}

// hardRate: resources.source.iops.hard (0 = không cấu hình).
func (p *Pipeline) hardRate() float64 {
	if p.cfg == nil {
		return 0
	}
	return float64(p.cfg.Resources.Source.IOPS.Hard)
}

// backgroundRate: R của background (token/giây) mà token bucket của snapshot dùng.
//   - static: soft limit hiện hành.
//   - grace-v2: phần background của arbiter (đã gồm luật P_lag theo pha).
//   - onoff: soft limit khi chạy; bootstrap_retention_risk → hard limit (tăng ưu tiên, 02 §7).
//
// Governor trả 0 (chưa tick) thì lùi về soft. Mọi governor bị chặn bởi hard limit ở token bucket.
func (p *Pipeline) backgroundRate() float64 {
	var rate float64
	if p.govAlgo != "static" && p.gov != nil {
		_, rate = p.gov.CurrentRate()
		if _, grace := p.gov.(*governor.GraceGovernor); !grace && p.retentionRisk.Load() {
			rate = math.Max(rate, p.hardRate())
		}
	}
	if p.govAlgo == "static" || rate <= 0 {
		rate = p.softRate() // soft limit hiện hành (cấu hình, hoặc `throttle set --soft`)
	}
	if hard := p.hardRate(); hard > 0 && rate > hard {
		rate = hard
	}
	return rate
}

// nextChunkRows: luật cỡ chunk của governor (02 §7) — rows · clamp(250 ms / thời gian chunk trước,
// 0,5, 2), rồi chi phí ước lượng ≤ R · 0,25 s với R = backgroundRate. Chi phí một row tính theo trang
// 16 KiB từ byte thực đọc (không có thì AVG_ROW_LENGTH).
//
// Trạng thái (avg row, cỡ chunk hiện hành) là của TỪNG BẢNG (snapRun): các bảng chạy song song không
// đọc/ghi đè cỡ chunk của nhau.
func (p *Pipeline) nextChunkRows(table model.TableID, st snapshot.ChunkStat) int64 {
	avgRow, chunkRows := &p.curAvgRow, &p.snapChunkRows
	if r := p.snapRunOf(table); r != nil {
		avgRow, chunkRows = &r.avgRow, &r.chunkRows
	}
	avg := avgRow.Load()
	if st.ReadRows > 0 && st.Bytes > 0 {
		avg = st.Bytes / st.ReadRows
	}
	if avg <= 0 {
		avg = 200
	}
	rows := st.Rows
	if rows <= 0 {
		rows = chunkRows.Load()
	}
	n := int64(governor.NextChunkRows(int(rows), st.Elapsed, float64(avg)/16384, p.backgroundRate()))
	chunkRows.Store(n)
	return n
}

// tokenBucket giãn nhịp kiểu trả sau (virtual scheduling): chunk đọc lúc start tốn d = chi phí / R; thời
// điểm được đọc chunk kế tiếp (tat) = max(tat, start) + d. Một reader: chunk kế tiếp bắt đầu đọc ≥ d sau
// lúc bắt đầu đọc chunk trước (thời gian đọc/flush đã nằm trong d). Nhiều reader: các khoản d cộng dồn,
// nên tổng tốc độ vẫn ≤ R.
type tokenBucket struct {
	mu  sync.Mutex
	tat time.Time
}

// reserve ghi nhận chi phí d của một chunk bắt đầu đọc lúc start và trả thời gian còn phải chờ tính từ now.
func (b *tokenBucket) reserve(start, now time.Time, d time.Duration) time.Duration {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.tat.Before(start) {
		b.tat = start
	}
	b.tat = b.tat.Add(d)
	if w := b.tat.Sub(now); w > 0 {
		return w
	}
	return 0
}

func (p *Pipeline) snapshotTable(ctx context.Context, id model.TableID) error {
	m := p.table(id)
	p.snapProgressMu.Lock()
	delete(p.snapProgressPct, id.String())
	p.snapProgressMu.Unlock()
	p.startSnapRun(id, m.AvgRow)
	defer p.endSnapRun(id)
	start := time.Now()
	p.log.Info("snapshot start", "table", id.String())
	if pl, ok := p.state.Plan(id.String()); ok && !pl.Empty && pl.NextPK > pl.MinPK {
		p.log.Info("snapshot resumes from saved plan", "table", id.String(), "next_pk", pl.NextPK, "max_pk", pl.MaxPK)
	}
	if p.pgChunks != nil {
		if err := p.pgChunks.WaitGate(ctx); err != nil {
			return err
		}
	}
	// Reader snapshot bắt đầu dùng cửa sổ L (windowSaturated); chờ cổng PG ở trên không tính.
	p.snapReaders.Add(1)
	defer p.snapReaders.Add(-1)
	rereads := p.snap.RereadKeysTotal.Load()
	for {
		var high uint64
		wait := func(ctx context.Context, set checkpoint.AppliedSet) error {
			if err := p.rendezvous(ctx, set); err != nil {
				return err
			}
			if p.srcEngine == model.EnginePG {
				high = set.High().LSN
			}
			return nil
		}
		var err error
		if m.PKNumeric {
			err = p.snap.SnapshotAdd(ctx, p.src, p.dst, id, m.PK[0], writableColumns(m), wait)
		} else {
			err = p.snap.SnapshotAddKeys(ctx, p.src, p.dst, id, m.PKCodec, writableColumns(m), wait)
		}
		if err != nil {
			return err
		}
		if p.srcEngine == model.EnginePG {
			// Rendezvous only establishes router progress. Make it durable before
			// deleting the saved bounds guard, and catch rereads routed meanwhile.
			retry, err := p.finishPGSnapshot(ctx, id, high)
			if err != nil {
				return err
			}
			if retry {
				continue
			}
		} else {
			if err := p.state.SetDone(id.String(), true); err != nil {
				return err
			}
			p.routeMu.Lock()
			p.snap.Manager.RemoveTable(id)
			p.routeMu.Unlock()
		}
		break
	}
	rereads = p.snap.RereadKeysTotal.Load() - rereads
	p.snapTablesDone.Add(1)
	p.log.Info("snapshot done", "table", id.String(), "duration", time.Since(start).String(),
		"reread_keys", rereads) // khóa được đọc lại do UPDATE đổi PK mà cột TOAST không đổi (02 §8)
	return nil
}

// finishPGSnapshot keeps the saved bounds guard until all routed work through
// the completion watermark is durably represented by the global checkpoint.
func (p *Pipeline) finishPGSnapshot(ctx context.Context, id model.TableID, high uint64) (bool, error) {
	if high == 0 {
		return false, fmt.Errorf("snapshot completion watermark missing for %s", id)
	}
	retry := false
	err := p.barrier(ctx, func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if len(p.snap.Manager.RereadBounds(id)) != 0 {
			retry = true
			return nil
		}
		if err := p.comp.Compact(ctx); err != nil {
			return fmt.Errorf("snapshot completion compaction: %w", err)
		}
		q := "SELECT applied FROM _strand_checkpoint WHERE pipeline_id = ? AND epoch = ?"
		if p.dstEngine == model.EnginePG {
			q = "SELECT applied FROM _strand_checkpoint WHERE pipeline_id = $1 AND epoch = $2"
		}
		var applied string
		if err := p.dst.QueryRowContext(ctx, q, p.id, p.epoch).Scan(&applied); err != nil {
			return fmt.Errorf("read snapshot completion checkpoint: %w", err)
		}
		set, err := checkpoint.ParseAppliedSet(model.EnginePG, applied)
		if err != nil {
			return fmt.Errorf("parse snapshot completion checkpoint: %w", err)
		}
		if set.Lwd().LSN < high {
			return fmt.Errorf("snapshot completion checkpoint %X does not cover watermark %X", set.Lwd().LSN, high)
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := p.state.SetDone(id.String(), true); err != nil {
			return err
		}
		p.snap.Manager.RemoveTable(id)
		return nil
	})
	return retry, err
}

// SnapshotAdd thêm một bảng khi pipeline đang chạy (strand snapshot add, 02 §10).
// Bảng chưa có trong pipeline được thêm vào ngay (metadata đọc từ source) và được ghi vào state cục bộ
// (added_tables) để giữ trong pipeline qua restart; muốn bỏ thì thêm vào tables.exclude.
func (p *Pipeline) SnapshotAdd(ctx context.Context, table string) error {
	s, t, ok := strings.Cut(table, ".")
	if !ok {
		return fmt.Errorf("table must be schema.table")
	}
	id := model.TableID{Schema: s, Table: t}
	if p.filter != nil && p.filter.excluded(id) {
		return excludedTableError(id)
	}
	if p.pgChunks != nil && p.pgChunks.GateErr != nil {
		return fmt.Errorf("logical snapshot from this PostgreSQL source is not possible: %w", p.pgChunks.GateErr)
	}
	if len(p.cascade.signatures) > 0 || len(p.pgCascade.signatures) > 0 {
		return cascadeConfigError("snapshot add is unavailable with cascading foreign keys; use a consistent seed for the expanded scope")
	}
	// Giành quyền add bảng một cách nguyên tử: hai lệnh đồng thời cho cùng bảng chỉ một lệnh đi tiếp
	// (review R14). Nhả khi trả lỗi sớm, hoặc khi goroutine snapshot kết thúc.
	if !p.claimSnapshotAdd(id) {
		return fmt.Errorf("table %s is already being snapshotted", id)
	}
	started := false
	defer func() {
		if !started {
			p.releaseSnapshotAdd(id)
		}
	}()
	if p.snap.Manager.IsRegistered(id) {
		return fmt.Errorf("table %s is already being snapshotted", id)
	}
	m := p.table(id)
	if m == nil {
		one, err := newTableFilter([]string{id.String()}, nil, p.cfg.Tables.Rename)
		if err != nil {
			return err
		}
		metas, err := p.loadTables(ctx, one)
		if err != nil {
			return err
		}
		if m = metas[id]; m == nil {
			return fmt.Errorf("table %s does not exist on source", id)
		}
		if len(m.PK) == 0 {
			return p.missingKeyError(ctx, id, m)
		}
		if m.Keyless {
			return p.keylessPendingError(ctx, id, m)
		}
		// review R10: bảng mới không được trùng tên đích với một bảng đã thuộc pipeline hoặc đang vào
		// pipeline. Giữ tên đích tới khi bảng đã vào p.tables (hoặc lệnh lỗi).
		unreserve, err := p.reserveTargets([]model.TableID{id})
		if err != nil {
			return err
		}
		defer unreserve()
	}
	// Cùng kiểm tra như lúc khởi động, trước DDL ở target, state và p.tables.
	if err := p.checkAdmission(ctx, []model.TableID{id}); err != nil {
		return err
	}
	if plan, err := p.planMySQLCascade(ctx, id); err != nil {
		return err
	} else if len(plan.signatures) > 0 {
		return cascadeConfigError("snapshot add cannot activate cascading foreign keys; seed the expanded scope")
	}
	if err := p.checkSnapshotKey(ctx, id, m); err != nil {
		return err
	}
	if err := p.checkPGPublication(ctx, []model.TableID{id}); err != nil {
		return err
	}
	if p.conv != nil {
		if err := p.conv.load(ctx, p.src, id); err != nil {
			return err
		}
	}
	// invariant: RS-1/2 — bảng đích sẵn sàng trước đăng ký range và trước event mới.
	if p.cfg.Bootstrap.CreateSchemaAuto() {
		if err := p.createTargetTables(ctx, []model.TableID{id}); err != nil {
			return err
		}
	}
	if err := p.loadTargetGenerated(ctx, map[model.TableID]*tableMeta{id: m}); err != nil {
		return err
	}
	if err := p.state.SetDone(id.String(), false); err != nil {
		return err
	}
	// Ghi nhớ bảng mới TRƯỚC khi nó vào p.tables: crash giữa chừng thì lần khởi động sau snapshot tiếp
	// (Done=false), không để bảng rời pipeline âm thầm.
	if p.table(id) == nil {
		// Ghi ở target trước (bền khi chuyển máy / mất state cục bộ), rồi ở state cục bộ.
		if err := recordTargetAddedTable(ctx, p.dst, p.dstEngine, p.id, id.String()); err != nil {
			return fmt.Errorf("record the added table on the target: %w", err)
		}
		if err := p.state.AddTable(id.String()); err != nil {
			return err
		}
	}
	// Đăng ký PK cho writer trước khi router bắt đầu đưa event của bảng vào pipeline.
	for _, w := range p.writers {
		setWriterKey(w, p.filter.Target(id), m)
	}
	p.routeMu.Lock()
	p.tablesMu.Lock()
	added := p.tables[id] == nil
	p.tables[id] = m
	p.tablesMu.Unlock()
	p.routeMu.Unlock()
	p.log.Info("snapshot add requested", "table", id.String(), "new_table", added)
	p.bootstrap.Store(true)
	started = true
	p.bgWork.Add(1)
	go func() {
		defer p.bgWork.Add(-1)
		err := p.snapshotTable(ctx, id)
		p.releaseSnapshotAdd(id)
		if err != nil {
			if ctx.Err() == nil {
				p.fail(fmt.Errorf("snapshot add %s: %w", id, err))
			}
			return
		}
		p.maybeFinishBootstrap()
	}()
	return nil
}

// claimSnapshotAdd giành bảng id cho một lệnh snapshot add; false nếu lệnh khác đang giữ (review R14).
func (p *Pipeline) claimSnapshotAdd(id model.TableID) bool {
	p.snapAddMu.Lock()
	defer p.snapAddMu.Unlock()
	if p.snapAdding[id] {
		return false
	}
	if p.snapAdding == nil {
		p.snapAdding = map[model.TableID]bool{}
	}
	p.snapAdding[id] = true
	return true
}

func (p *Pipeline) releaseSnapshotAdd(id model.TableID) {
	p.snapAddMu.Lock()
	delete(p.snapAdding, id)
	p.snapAddMu.Unlock()
}

// ---------------------------------------------------------------------------
// Coordinator: metric, lag, retention
// ---------------------------------------------------------------------------

func (p *Pipeline) watchCompactor(ctx context.Context) {
	t := time.NewTicker(200 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if err := p.comp.Err(); err != nil && exitcode.GetExitCode(err) == exitcode.Fenced {
				p.fail(err)
				return
			}
		}
	}
}

// lagSeconds: độ trễ so với source. Hàng đợi nội bộ còn việc (Lwd < admitted) thì lag = now − SourceTS của
// Txn mới nhất. Hàng đợi rỗng nhưng đầu source đang đi trước vị trí reader đã đọc (srcAhead: pause, reader
// bị backpressure/governor/breaker chặn, hoặc đơn giản chậm hơn source) thì vẫn có lag: dùng cùng mốc
// thời gian — là CẬN DƯỚI (Txn chưa đọc chắc chắn mới hơn mốc này). Source không có gì mới (hoặc thăm dò
// lỗi) thì rỗng = 0 như trước.
func (p *Pipeline) lagSeconds() float64 {
	if p.sched.Lwd() >= p.admitted.Load() && !p.srcAhead.Load() {
		return 0
	}
	ts := p.lastSourceTS.Load()
	if ts == 0 {
		ts = p.lastRoutedTS.Load()
	}
	if ts == 0 {
		return 0
	}
	return time.Since(time.Unix(ts, 0)).Seconds()
}

const (
	sourceHeadUnknown uint32 = iota
	sourceHeadCaughtUp
	sourceHeadAhead
)

// pollSourceAhead cập nhật srcAhead từ đầu source (cùng phép so với caughtUpWithSource). Chỉ gọi từ monitor.
func (p *Pipeline) pollSourceAhead(ctx context.Context) {
	caught, known := p.sourceHeadState(ctx)
	p.srcAhead.Store(known && !caught)
	switch {
	case !known:
		p.sourceHead.Store(sourceHeadUnknown)
	case caught:
		p.sourceHead.Store(sourceHeadCaughtUp)
	default:
		p.sourceHead.Store(sourceHeadAhead)
	}
}

func (p *Pipeline) monitor(ctx context.Context) {
	lagSLO := durationOr(p.cfg.Governor.LagSLO, 5*time.Second)
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		p.throughput.sample(p.appliedRows.Load(), time.Now())
		phase := "synced"
		if p.bootstrap.Load() {
			phase = "bootstrap"
		}
		if phase != "bootstrap" {
			p.pollSourceAhead(ctx)
		} else {
			p.sourceHead.Store(sourceHeadUnknown)
			p.srcAhead.Store(false) // bootstrap có cách tính lag riêng bên dưới
		}
		lag := p.lagSeconds()
		// Bootstrap: lag = khoảng cách reader → head (router so với commit mới nhất ở source).
		if phase == "bootstrap" {
			if ts := p.lastRoutedTS.Load(); ts > 0 && !p.caughtUpWithSource(ctx) {
				lag = time.Since(time.Unix(ts, 0)).Seconds()
			}
		}
		p.metrics.LagSeconds.WithLabelValues(p.id, phase).Set(lag)
		p.metrics.Holes.WithLabelValues(p.id).Set(float64(p.sched.Holes()))
		p.updateMetrics()
		if p.strict {
			// strict: không có row delta, row toàn cục ghi cùng mỗi commit (quy tắc 5).
			p.metrics.CheckpointCompactionLagSeconds.WithLabelValues(p.id).Set(0)
		} else if ls := p.comp.LastSuccess(); !ls.IsZero() {
			p.metrics.CheckpointCompactionLagSeconds.WithLabelValues(p.id).Set(time.Since(ls).Seconds())
		}
		if p.sched.Lwd() >= p.admitted.Load() {
			p.health.RecordProgress() // không có việc tồn đọng: vẫn coi là tiến
		}
		// P_lag theo pha (02 §7): ở bootstrap, P_lag ≥ 1 thì báo bootstrap_retention_risk và
		// TĂNG ưu tiên snapshot (không giãn chunk) thay vì dừng, để không tự khóa chết.
		if phase == "bootstrap" {
			pLag := math.Max(lag/lagSLO.Seconds(), p.walRetainedPressure())
			if pLag >= 1 && !p.retentionRisk.Swap(true) {
				p.log.Warn("bootstrap_retention_risk: reader lag exceeds lag_slo during bootstrap; prioritising snapshot",
					"code", "bootstrap_retention_risk", "lag_seconds", lag, "lag_slo", lagSLO.String())
			}
			headroom, ok := p.retentionHeadroom(ctx)
			p.setRetentionHeadroom(phase, headroom, ok)
		} else {
			p.setRetentionHeadroom(phase, 0, false)
		}
	}
}

// setRetentionHeadroom: strand_retention_headroom_seconds chỉ có nghĩa trong bootstrap. Ngoài bootstrap
// (và trước lần đo đầu tiên) gauge là NaN: "không đo", để rule StrandRetentionRisk `< 3600` không báo
// (NaN < 3600 là false trong PromQL) mà headroom âm (binlog cần đọc đã bị purge) vẫn báo. Trước đây gauge
// giữ giá trị cuối của bootstrap nên alert báo mãi sau khi bản sao ban đầu đã xong; giá trị 0 thay thế
// cũng sai vì 0 < 3600.
func (p *Pipeline) setRetentionHeadroom(phase string, headroom float64, ok bool) {
	g := p.metrics.RetentionHeadroomSeconds.WithLabelValues(p.id)
	switch {
	case phase != "bootstrap":
		g.Set(math.NaN())
	case ok:
		g.Set(headroom)
	}
}

func parseBytes(s string) float64 {
	s = strings.TrimSpace(strings.ToUpper(s))
	mult := 1.0
	for _, u := range []struct {
		suf string
		m   float64
	}{{"GIB", 1 << 30}, {"MIB", 1 << 20}, {"KIB", 1 << 10}, {"TIB", 1 << 40}, {"GB", 1e9}, {"MB", 1e6}, {"KB", 1e3}} {
		if strings.HasSuffix(s, u.suf) {
			s, mult = strings.TrimSuffix(s, u.suf), u.m
			break
		}
	}
	var v float64
	fmt.Sscanf(s, "%f", &v)
	return v * mult
}

// updateMetrics cập nhật các gauge theo 02 §11 mà không có nơi phát sinh tự nhiên.
func (p *Pipeline) updateMetrics() {
	m := p.metrics
	m.SchedulerPendingBytes.WithLabelValues(p.id).Set(float64(p.sched.PendingBytes()))
	p.tablesMu.RLock()
	for id := range p.tables {
		t := p.filter.Target(id).String()
		m.WritesetEntries.WithLabelValues(p.id, t).Set(float64(p.sched.TableWritesetEntries(t)))
	}
	p.tablesMu.RUnlock()
	active := p.snap.Manager.StateCounts()
	p.tablesMu.RLock()
	for id := range p.tables {
		name := id.String()
		if _, ok := active[name]; !ok && p.state.IsDone(name) {
			// Bảng đã xong: bỏ các dòng trạng thái cũ (trước đây còn lại với giá trị 0, trông như đang dở).
			for _, st := range []string{"Pending", "Reading", "Rendezvous", "Flushing"} {
				m.SnapshotRanges.DeleteLabelValues(p.id, name, st)
			}
			m.SnapshotRanges.WithLabelValues(p.id, name, "Done").Set(1)
			m.SeedProgressRatio.WithLabelValues(p.id, name).Set(1)
		}
	}
	p.tablesMu.RUnlock()
	for table, counts := range active {
		for _, st := range []string{"Pending", "Reading", "Rendezvous", "Flushing", "Done"} {
			m.SnapshotRanges.WithLabelValues(p.id, table, st).Set(float64(counts[st]))
		}
		if pl, ok := p.state.Plan(table); ok && pl.MaxPK > pl.MinPK {
			// Tính trên float64: NextPK-MinPK / MaxPK-MinPK+1 tràn int64 khi khoảng PK rộng hơn MaxInt64.
			ratio := (float64(pl.NextPK) - float64(pl.MinPK)) / (float64(pl.MaxPK) - float64(pl.MinPK) + 1)
			if pl.Finished {
				ratio = 1
			}
			m.SeedProgressRatio.WithLabelValues(p.id, table).Set(ratio)
		}
	}
	// Thao tác xuyên range đang chờ: khóa chờ đọc lại do UPDATE đổi PK mà cột TOAST không đổi (chỉ
	// source PG, 02 §8; MySQL luôn 0).
	pending, oldest := p.snap.Manager.PendingCrossRange(time.Now())
	m.PendingCrossRange.WithLabelValues(p.id).Set(float64(pending))
	m.PendingCrossRangeOldestSeconds.WithLabelValues(p.id).Set(oldest.Seconds())
	// onoff/static không ước lượng độ nhạy; GRACE v2 tự xuất metric này mỗi tick.
	if _, grace := p.gov.(*governor.GraceGovernor); !grace {
		m.SensitivityUnknown.WithLabelValues(p.id).Set(0)
	}
	if p.prefetch != nil {
		u := p.prefetch.Usage()
		m.SpoolBytes.WithLabelValues(p.id, "local").Set(float64(u.LocalBytes))
		m.SpoolBytes.WithLabelValues(p.id, "bucket").Set(float64(u.BucketBytes))
	} else {
		m.SpoolBytes.WithLabelValues(p.id, "local").Set(0)
		m.SpoolBytes.WithLabelValues(p.id, "bucket").Set(0)
	}
	m.SpoolCapacityBytes.WithLabelValues(p.id, "local").Set(parseBytes(p.cfg.Resources.Spool.Hard))
	m.SpoolCapacityBytes.WithLabelValues(p.id, "bucket").Set(0)
	if p.gov != nil && p.govAlgo == "static" {
		m.GovernorRateTokens.WithLabelValues(p.id, "source_iops").Set(p.softRate())
	}
	if p.gov != nil {
		m.GovernorLimit.WithLabelValues(p.id, "soft").Set(p.softRate())
		if p.govHardRate > 0 {
			m.GovernorLimit.WithLabelValues(p.id, "hard").Set(p.govHardRate)
		}
	}
	m.VerifyMismatchTotal.WithLabelValues(p.id, "").Add(0)
	m.VerifyUnverifiableHotTotal.WithLabelValues(p.id, "").Add(0)
	m.FencedTotal.WithLabelValues(p.id).Add(0)
	m.ApplyTxnTotal.WithLabelValues(p.id).Add(0)
	m.ApplyRowsTotal.WithLabelValues(p.id).Add(0)
	m.RetentionHeadroomSeconds.WithLabelValues(p.id).Set(math.NaN()) // chưa đo: xem setRetentionHeadroom
	m.GovernorZone.WithLabelValues(p.id)
	m.GovernorPressure.WithLabelValues(p.id, "replica_lag")
	m.BreakerOpen.WithLabelValues(p.id)
	m.CheckpointCompactionLagSeconds.WithLabelValues(p.id)
	m.LagSeconds.WithLabelValues(p.id, "synced")
}

func (p *Pipeline) caughtUpWithSource(ctx context.Context) bool {
	caught, known := p.sourceHeadState(ctx)
	return known && caught
}

// sourceHeadState: caught = reader đã đọc tới đầu source; known = false khi không xác định được (không có
// engine hỗ trợ, thiếu pgSignals, lỗi truy vấn) — khi đó caught luôn false.
func (p *Pipeline) sourceHeadState(ctx context.Context) (caught, known bool) {
	if p.srcEngine == model.EnginePG {
		// PG không có tập GTID để so: walsender của slot đã gửi tới head (02 §7: lag bootstrap = khoảng
		// cách reader → head). Trước đây luôn false → source PG rảnh vài giây là lag "tăng" mãi và
		// bootstrap_retention_risk bật sai.
		if p.pgSignals == nil {
			return false, false
		}
		qctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		s, err := p.pgSignals.Sample(qctx)
		if err != nil {
			return false, false
		}
		return s.ReaderCaughtUp(governor.PGCaughtUpSlackBytes), true
	}
	if p.srcEngine != model.EngineMySQL {
		return false, false
	}
	if p.posMode {
		qctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		return p.posCaughtUpState(qctx)
	}
	var executed string
	qctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if err := p.src.QueryRowContext(qctx, "SELECT @@GLOBAL.gtid_executed").Scan(&executed); err != nil {
		return false, false
	}
	set, err := checkpoint.ParseMySQLGTIDSet(executed)
	if err != nil {
		return false, false
	}
	p.seenMu.Lock()
	defer p.seenMu.Unlock()
	return set.IsSubsetOf(p.seen.(*checkpoint.MySQLAppliedSet)), true
}

// retentionHeadroom ước lượng số giây còn lại trước khi source xóa binlog mà reader chưa đọc.
func (p *Pipeline) retentionHeadroom(ctx context.Context) (float64, bool) {
	qctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	// 5.7 không có binlog_expire_logs_seconds: mysqlver đọc expire_logs_days * 86400.
	expire, err := mysqlver.BinlogRetentionSeconds(qctx, p.src)
	if err != nil || expire <= 0 {
		return 0, false
	}
	ts := p.lastRoutedTS.Load()
	if ts == 0 {
		return float64(expire), true
	}
	return float64(expire) - time.Since(time.Unix(ts, 0)).Seconds(), true
}

// isRetryable: lỗi khóa của InnoDB (1213 deadlock, 1205 lock wait timeout) hoặc lỗi tạm thời
// của PG (deadlock, serialization failure): cả transaction đã rollback nên apply lại là an toàn.
func isRetryable(err error) bool {
	var me *drivermysql.MySQLError
	if errors.As(err, &me) {
		return me.Number == 1213 || me.Number == 1205
	}
	return writer.IsPGRetryable(err)
}

// chunkReadPages: chi phí đọc một chunk tính theo trang 16 KiB, để giãn nhịp snapshot theo R (token/giây).
// Dùng số byte row thật của chunk vừa đọc. Trước đây luôn lấy AVG_ROW_LENGTH × số row MẶC ĐỊNH của chunk,
// bỏ qua chunk_rows cấu hình và dùng thống kê có thể đã cũ (bảng mới tạo có vài row → AVG_ROW_LENGTH
// hàng KB) — chunk 500 row bị tính như hàng nghìn trang, mỗi chunk chờ hàng phút (e2e N10). Không biết byte
// (≤ 0) thì lùi về AVG_ROW_LENGTH × chunk_rows hiệu lực. Tối thiểu một trang.
func chunkReadPages(chunkBytes, avgRow, chunkRows int64) float64 {
	if chunkBytes > 0 {
		return math.Max(1, float64(chunkBytes)/16384)
	}
	if avgRow <= 0 {
		avgRow = 200
	}
	if chunkRows <= 0 {
		chunkRows = snapshot.DefaultChunkOptions().DefaultChunkRows
	}
	return math.Max(1, float64(avgRow*chunkRows)/16384)
}

// workerContext: context của writer/worker. KHÔNG kế thừa việc hủy của ctx khi dừng theo yêu cầu (SIGTERM):
// trước đây wctx là con của ctx nên SIGTERM hủy ngay các batch đang ghi dở, drain thấy lỗi của scheduler
// và thoát tức thì — vi phạm 03 §4 (ShutdownTimeout: chờ writer xong) và log "stopped cleanly" trong khi
// Txn đã Admit chưa được apply (e2e G2-8 / F11: test so dữ liệu ngay sau khi dừng thấy thiếu các Txn cuối).
// Khi ctx bị hủy vì pipeline lỗi (failed() != nil) thì worker bị hủy ngay như cũ; khi dừng theo yêu cầu,
// bên gọi hủy wctx sau khi drain xong (hoặc hết ShutdownTimeout).
func workerContext(ctx context.Context, failed func() error) (context.Context, context.CancelFunc) {
	wctx, wcancel := context.WithCancel(context.WithoutCancel(ctx))
	stop := context.AfterFunc(ctx, func() {
		if failed() != nil {
			wcancel()
		}
	})
	return wctx, func() {
		stop()
		wcancel()
	}
}
