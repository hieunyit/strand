package metrics

import (
	"bufio"
	"database/sql"
	"os"
	"strconv"
	"strings"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
)

// Traffic, apply latency and governor limit metrics (all labelled by pipeline only: their series count
// does not grow with the number of tables).
type Traffic struct {
	// strand_source_events_total: messages received from the source change stream (MySQL binlog
	// events, PostgreSQL XLogData messages, MongoDB change events).
	SourceEventsTotal *prometheus.CounterVec
	// strand_source_read_bytes_total: bytes of those messages (PostgreSQL: every CopyData message,
	// keepalives included).
	SourceReadBytesTotal *prometheus.CounterVec
	// strand_snapshot_read_rows_total / _bytes_total: rows and bytes read by the initial copy.
	SnapshotReadRowsTotal  *prometheus.CounterVec
	SnapshotReadBytesTotal *prometheus.CounterVec
	// strand_target_statements_total: data statements of committed batches (MySQL: statements in the
	// batch queue; PostgreSQL: Exec, Query, COPY and batched statements). Worker delta and checkpoint
	// statements are not counted.
	TargetStatementsTotal *prometheus.CounterVec
	// strand_target_write_bytes_total: estimated payload of those statements (SQL text + encoded
	// parameters, COPY values): an estimate, not bytes on the wire.
	TargetWriteBytesTotal *prometheus.CounterVec

	// Apply latency.
	ApplyBatchDuration      *prometheus.HistogramVec
	ApplyBatchRows          *prometheus.HistogramVec
	TargetCommitDuration    *prometheus.HistogramVec
	CheckpointWriteDuration *prometheus.HistogramVec

	// strand_governor_limit{kind="soft|hard"}: configured source IOPS limits, to draw next to
	// strand_governor_rate_tokens{resource="source_iops"}.
	GovernorLimit *prometheus.GaugeVec
}

// Buckets: apply and commit from 1 ms to ~65 s; rows of a batch from 1 to 32768.
var (
	latencyBuckets = prometheus.ExponentialBuckets(0.001, 2, 17)
	rowBuckets     = prometheus.ExponentialBuckets(1, 2, 16)
)

func newTraffic() Traffic {
	counter := func(name, help string) *prometheus.CounterVec {
		return prometheus.NewCounterVec(prometheus.CounterOpts{Name: name, Help: help}, []string{"pipeline"})
	}
	hist := func(name, help string, b []float64) *prometheus.HistogramVec {
		return prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: name, Help: help, Buckets: b}, []string{"pipeline"})
	}
	return Traffic{
		SourceEventsTotal:      counter("strand_source_events_total", "Messages received from the source change stream (binlog events, WAL messages, change events)."),
		SourceReadBytesTotal:   counter("strand_source_read_bytes_total", "Bytes received from the source change stream."),
		SnapshotReadRowsTotal:  counter("strand_snapshot_read_rows_total", "Rows read from the source by the initial copy (snapshot)."),
		SnapshotReadBytesTotal: counter("strand_snapshot_read_bytes_total", "Bytes read from the source by the initial copy (snapshot), estimated from the row values."),
		TargetStatementsTotal:  counter("strand_target_statements_total", "Data statements of batches committed on the target."),
		TargetWriteBytesTotal:  counter("strand_target_write_bytes_total", "Estimated bytes of the data statements committed on the target (SQL text and parameters, not wire bytes)."),
		ApplyBatchDuration: hist("strand_apply_batch_duration_seconds",
			"Time to apply a batch on the target, from the first attempt to its commit (retries and, in strict mode, waits for the commit turn included).", latencyBuckets),
		ApplyBatchRows: hist("strand_apply_batch_rows", "Source rows in a batch committed on the target.", rowBuckets),
		TargetCommitDuration: hist("strand_target_commit_duration_seconds",
			"Duration of the COMMIT of a batch transaction on the target.", latencyBuckets),
		CheckpointWriteDuration: hist("strand_checkpoint_write_duration_seconds",
			"Duration of a write of the global checkpoint row by compaction.", latencyBuckets),
		GovernorLimit: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "strand_governor_limit",
			Help: "Source IOPS limits of the governor (kind=soft|hard), in the unit of strand_governor_rate_tokens.",
		}, []string{"pipeline", "kind"}),
	}
}

func (t Traffic) collectors() []prometheus.Collector {
	return []prometheus.Collector{
		t.SourceEventsTotal, t.SourceReadBytesTotal, t.SnapshotReadRowsTotal, t.SnapshotReadBytesTotal,
		t.TargetStatementsTotal, t.TargetWriteBytesTotal, t.ApplyBatchDuration, t.ApplyBatchRows,
		t.TargetCommitDuration, t.CheckpointWriteDuration, t.GovernorLimit,
	}
}

// SourceTraffic returns a function counting one message of n bytes received from the source, with the
// counters of pipeline resolved once (it runs for every event).
func (m *Metrics) SourceTraffic(pipeline string) func(events, bytes int) {
	ev := m.SourceEventsTotal.WithLabelValues(pipeline)
	by := m.SourceReadBytesTotal.WithLabelValues(pipeline)
	return func(events, bytes int) {
		if events > 0 {
			ev.Add(float64(events))
		}
		if bytes > 0 {
			by.Add(float64(bytes))
		}
	}
}

// RegisterDBStats exports the pool statistics of db (go_sql_*{db_name=name, pipeline=pipeline}).
// Registering the same name twice is ignored.
func (m *Metrics) RegisterDBStats(pipeline, name string, db *sql.DB) {
	if db == nil {
		return
	}
	reg := prometheus.WrapRegistererWith(prometheus.Labels{"pipeline": pipeline}, m.Registry)
	_ = reg.Register(collectors.NewDBStatsCollector(db, name))
}

// procIOPath: per-process I/O counters (Linux).
var procIOPath = "/proc/self/io"

// processIOCollector exports the storage I/O of this process from /proc/self/io: read_bytes and
// write_bytes are what reached the block layer (spool spills, temporary files), unlike rchar/wchar which
// count every read and write, sockets included. Nothing is exported where the file is missing.
type processIOCollector struct {
	read, write *prometheus.Desc
}

func newProcessIOCollector() *processIOCollector {
	return &processIOCollector{
		read:  prometheus.NewDesc("process_io_read_bytes_total", "Bytes this process caused to be read from storage (/proc/self/io read_bytes).", nil, nil),
		write: prometheus.NewDesc("process_io_write_bytes_total", "Bytes this process caused to be written to storage (/proc/self/io write_bytes).", nil, nil),
	}
}

func (c *processIOCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.read
	ch <- c.write
}

func (c *processIOCollector) Collect(ch chan<- prometheus.Metric) {
	v, ok := readProcIO(procIOPath)
	if !ok {
		return
	}
	if n, ok := v["read_bytes"]; ok {
		ch <- prometheus.MustNewConstMetric(c.read, prometheus.CounterValue, float64(n))
	}
	if n, ok := v["write_bytes"]; ok {
		ch <- prometheus.MustNewConstMetric(c.write, prometheus.CounterValue, float64(n))
	}
}

func readProcIO(path string) (map[string]uint64, bool) {
	f, err := os.Open(path)
	if err != nil {
		return nil, false
	}
	defer f.Close()
	out := map[string]uint64{}
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		k, v, ok := strings.Cut(sc.Text(), ":")
		if !ok {
			continue
		}
		if n, err := strconv.ParseUint(strings.TrimSpace(v), 10, 64); err == nil {
			out[strings.TrimSpace(k)] = n
		}
	}
	return out, sc.Err() == nil
}
