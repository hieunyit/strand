package runner

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"strand/internal/backup"
)

// Env is what a managed backup operation needs.
type Env struct {
	Getenv  Getenv
	Catalog *backup.Catalog
	// Repo looks up a repository definition by id.
	Repo func(ctx context.Context, id string) (backup.Repo, bool, error)
	Keys *backup.Keyring
	Log  io.Writer
	// ProgressEvery is how often a running backup logs its progress (default 30s).
	ProgressEvery time.Duration
	// Audit records an operation; a failure makes the operation fail (fail-closed).
	Audit func(ctx context.Context, action, result string, detail map[string]any) error
	Now   func() time.Time
	// ReadBack re-reads and decodes every new payload before completing it (default true).
	NoReadBack bool
	// TryLock runs fn under an exclusive lock shared by every Strand process using the same catalog
	// (store.TryLocked); ran is false when another holder has the key. Restores lock their target server.
	TryLock func(ctx context.Context, key string, fn func(ctx context.Context) error) (ran bool, err error)
}

func (e *Env) now() time.Time {
	if e.Now != nil {
		return e.Now().UTC()
	}
	return time.Now().UTC()
}

func (e *Env) logf(format string, args ...any) {
	if e.Log != nil {
		fmt.Fprintf(e.Log, format+"\n", args...)
	}
}

func (e *Env) audit(ctx context.Context, action string, err error, detail map[string]any) error {
	if e.Audit == nil {
		return err
	}
	result := "ok"
	if err != nil {
		result, detail["error"] = "error", err.Error()
	}
	if aerr := e.Audit(ctx, action, result, detail); aerr != nil {
		return errors.Join(err, aerr)
	}
	return err
}

// NewID returns a new backup id with a prefix.
func NewID(prefix string) string {
	var b [12]byte
	_, _ = rand.Read(b[:])
	return prefix + "-" + hex.EncodeToString(b[:])
}

// OpenJobRepository opens the repository of a job (its repository row, else the default S3 + bucket).
func (e *Env) OpenJobRepository(ctx context.Context, repoID, bucket, prefix string) (*Repository, error) {
	var def *backup.Repo
	if repoID != "" {
		r, ok, err := e.Repo(ctx, repoID)
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, fmt.Errorf("backup repository %q does not exist", repoID)
		}
		def = &r
		if bucket != "" && bucket != r.Bucket {
			def.Bucket = bucket
		}
	}
	return OpenRepository(e.Getenv, def, bucket, prefix, 0, 0)
}

// OpenRecordRepository opens the repository holding rec.
func (e *Env) OpenRecordRepository(ctx context.Context, rec backup.Record) (*Repository, error) {
	return e.OpenJobRepository(ctx, rec.Repository, rec.Bucket, "")
}

func (e *Env) encodeOptions(job backup.Job) (backup.EncodeOptions, error) {
	opt := backup.EncodeOptions{Compress: job.Compress, Algorithm: job.Compression, Level: job.CompressLevel}
	if job.Encrypt {
		if e.Keys == nil || e.Keys.Active == nil {
			return opt, errors.New("job requires encryption but no key is configured (STRAND_BACKUP_ENCRYPTION_KEYS)")
		}
		k := *e.Keys.Active
		opt.Key = &k
	}
	return opt, nil
}

func safeSegment(s string) string {
	var b strings.Builder
	for _, r := range s {
		if r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '-' || r == '_' || r == '.' {
			b.WriteRune(r)
		} else {
			b.WriteByte('-')
		}
	}
	out := strings.Trim(b.String(), ".-")
	if out == "" {
		return "source"
	}
	return out
}

// payloadName is the object name of a method's payload.
func payloadName(method, format string) string {
	name := map[string]string{
		backup.MethodMySQLDump: "dump.sql", backup.MethodMariaDBDump: "dump.sql", backup.MethodPGDump: "dump.pgdump",
		backup.MethodPGBaseBackup: "base.tar", backup.MethodMongodump: "dump.archive", backup.MethodMydumper: "mydumper.tar",
	}[method]
	if name == "" {
		name = "artifact"
	}
	return name + backup.FormatExt(format)
}

// RunJob takes one backup with a built-in method and returns its complete catalog record.
func (e *Env) RunJob(ctx context.Context, job backup.Job) (rec backup.Record, err error) {
	if job.IsCustom() {
		return backup.Record{}, errors.New("RunJob handles built-in methods; custom jobs run their wrapper")
	}
	if backup.IsUnsupportedMethod(job.Method) {
		return backup.Record{}, fmt.Errorf("method %q is unsupported (removed: runs on the database host)", job.Method)
	}
	if err := checkRuntimeTLS(job.Engine(), job.Conn); err != nil {
		return backup.Record{}, err
	}
	// Resolve the native tool before touching the repository or the catalog: a missing tool must not leave
	// a failed restore point behind.
	if err := CheckTools(e.Getenv, BackupToolNeeds(job.Method)); err != nil {
		return backup.Record{}, err
	}
	repo, err := e.OpenJobRepository(ctx, job.Repository, job.Bucket, job.Prefix)
	if err != nil {
		return backup.Record{}, err
	}
	e.logf("repository %s opened: %s", orDefault(repo.ID, "(job bucket)"), repo.URI(""))
	enc, err := e.encodeOptions(job)
	if err != nil {
		return backup.Record{}, err
	}
	id := NewID("bkp")
	kind, parent := backup.KindFull, ""
	key := repo.Key(safeSegment(job.Source), id, payloadName(job.Method, enc.Format()))
	rec = backup.Record{ID: id, Source: job.Source, Engine: job.Engine(), Tool: job.Method, Bucket: repo.Bucket,
		ObjectKey: key, ManifestURI: repo.URI(repo.Key(safeSegment(job.Source), id, "manifest.json")),
		Status: backup.StatusQueued, CreatedAt: e.now(), JobID: job.ID, Repository: repo.ID, Method: job.Method,
		Kind: kind, ParentID: parent}
	defer func() {
		err = e.audit(context.WithoutCancel(ctx), "backup.run", err, map[string]any{"backup_id": id, "job": job.ID,
			"source": job.Source, "method": job.Method, "kind": kind, "object": repo.URI(key)})
	}()
	if _, _, err := e.Catalog.Create(ctx, rec); err != nil {
		return backup.Record{}, fmt.Errorf("create catalog record: %w", err)
	}
	fail := func(cause error) (backup.Record, error) {
		fctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		_, _, _ = e.Catalog.UpdateStatus(fctx, id, backup.StatusFailed, nil)
		return backup.Record{}, cause
	}
	if _, _, err := e.Catalog.UpdateStatus(ctx, id, backup.StatusUploading, nil); err != nil {
		return fail(err)
	}
	e.logf("backup %s: %s %s backup of %s to %s (format %s%s)", id, job.Method, kind, job.Source, repo.URI(key), enc.Format(),
		map[bool]string{true: ", compression " + enc.Compression(), false: ""}[enc.Compress])
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	started := e.now()
	// Record the stored object version and its Object Lock retention as soon as the upload succeeds: a
	// later step can still fail the run, and a failed record without them would let DeleteRecord pass
	// the lock check and delete only the current version (leaving the locked version behind, billed).
	stored := func(res PayloadResult) error {
		var m backup.Meta
		applyPayloadMeta(&m, res, enc)
		if _, _, err := e.Catalog.UpdateMeta(ctx, id, rec.Engine, m); err != nil {
			return fmt.Errorf("record uploaded payload version: %w", err)
		}
		return nil
	}
	meta, res, err := e.stream(runCtx, job, repo, key, enc, stored)
	if err != nil {
		return fail(err)
	}
	ended := e.now()
	took := ended.Sub(started)
	ratio := ""
	if res.Object.Size > 0 && res.Plain.PlainBytes > 0 {
		ratio = fmt.Sprintf(", %.1fx smaller", float64(res.Plain.PlainBytes)/float64(res.Object.Size))
	}
	e.logf("uploaded %s of backup data as %s stored%s in %s (%s)", humanBytes(res.Plain.PlainBytes), humanBytes(res.Object.Size), ratio,
		took.Round(time.Millisecond), rate(res.Plain.PlainBytes, took))
	if p := meta.Position; p.GTIDSet != "" || p.BinlogFile != "" || p.LSN != "" || p.OplogTS != "" {
		e.logf("consistent position: %s", describePosition(p))
	}
	meta.StartTime, meta.EndTime = &started, &ended
	if meta.Details == nil {
		meta.Details = map[string]string{}
	}
	// Record scope from the invocation that produced the payload, including
	// methods that return early from stream (for example mydumper).
	switch {
	case job.Method == backup.MethodPGBaseBackup:
		meta.Details["database_scope"] = "cluster"
	case len(job.Conn.Databases) > 0:
		meta.Details["databases"] = strings.Join(job.Conn.Databases, ",")
	case job.Method == backup.MethodMySQLDump || job.Method == backup.MethodMariaDBDump || job.Method == backup.MethodMongodump || job.Method == backup.MethodMydumper:
		meta.Details["database_scope"] = "all"
	}
	meta.Details["duration_ms"] = fmt.Sprint(e.now().Sub(started).Milliseconds())
	applyPayloadMeta(&meta, res, enc)
	if rec, _, err = e.Catalog.UpdateMeta(ctx, id, rec.Engine, meta); err != nil {
		return fail(fmt.Errorf("record backup metadata: %w", err))
	}
	return e.finalize(ctx, repo, rec, res.Object.Size, res.Object.SHA256, job.Retention.LockDays, fail)
}

// applyPayloadMeta copies what the upload of a payload determined (format, plaintext digest, object
// version and Object Lock retention) into m.
func applyPayloadMeta(m *backup.Meta, res PayloadResult, enc backup.EncodeOptions) {
	m.Format, m.PlainBytes, m.PlainSHA256, m.VersionID = res.Format, res.Plain.PlainBytes, res.Plain.PlainSHA256, res.Object.VersionID
	m.Compression = enc.Compression()
	if enc.Key != nil {
		m.KeyID = enc.Key.ID
	}
	if res.Lock.LockMode != "" {
		t := res.Lock.RetainUntil
		m.LockMode, m.RetainUntil = res.Lock.LockMode, &t
	}
}

// finalize verifies the stored payload, writes the manifest sidecar and completes the record.
func (e *Env) finalize(ctx context.Context, repo *Repository, rec backup.Record, size int64, sha string, lockDays int,
	fail func(error) (backup.Record, error)) (backup.Record, error) {
	if _, _, err := e.Catalog.UpdateStatus(ctx, rec.ID, backup.StatusVerifying, nil); err != nil {
		return fail(err)
	}
	e.logf("verifying %s: object size and checksum", repo.URI(rec.ObjectKey))
	head, err := repo.Store.HeadVersion(ctx, rec.ObjectKey, rec.VersionID)
	if err != nil {
		return fail(fmt.Errorf("verify uploaded payload: %w", err))
	}
	if head.Size != size || (head.SHA256 != "" && !strings.EqualFold(head.SHA256, sha)) {
		return fail(errors.New("verify uploaded payload: size or SHA-256 metadata differs"))
	}
	if !e.NoReadBack {
		check := rec
		check.Bytes, check.SHA256 = size, sha
		body, err := repo.OpenPayload(ctx, check, e.Keys)
		if err == nil {
			_, err = io.Copy(io.Discard, body)
			body.Close()
		}
		if err != nil {
			return fail(fmt.Errorf("read-back verification: %w", err))
		}
		e.logf("read-back verification ok: the stored payload decodes to the recorded SHA-256")
	}
	manifest := rec
	manifest.Bytes, manifest.SHA256, manifest.Status = size, sha, backup.StatusComplete
	manifestKey := strings.TrimPrefix(rec.ManifestURI, "s3://"+rec.Bucket+"/")
	if manifestKey == rec.ObjectKey {
		// Log segments are self-describing (the catalog row is their manifest): no sidecar.
		out, _, err := e.Catalog.Finalize(ctx, rec.ID, backup.StatusVerifying, size, sha, rec.ManifestURI, e.now())
		if err != nil {
			return fail(fmt.Errorf("finalize catalog record: %w", err))
		}
		return out, nil
	}
	minfo, err := repo.PutJSON(ctx, manifestKey, manifest, lockDays)
	if err != nil {
		return fail(fmt.Errorf("upload manifest sidecar: %w", err))
	}
	e.logf("manifest written: %s", rec.ManifestURI)
	// The sidecar says complete before the catalog does (Finalize needs the manifest URI). If a later
	// step fails, do not leave a "complete" manifest next to a failed record: a repository re-indexed
	// from its manifests would resurrect the failed backup.
	failRecord := fail
	fail = func(cause error) (backup.Record, error) {
		e.withdrawManifest(ctx, repo, manifestKey, minfo.VersionID, manifest, lockDays)
		return failRecord(cause)
	}
	if minfo.VersionID != "" {
		m := backup.MetaOf(rec)
		if m.Details == nil {
			m.Details = map[string]string{}
		}
		m.Details["manifest_version"] = minfo.VersionID
		if rec, _, err = e.Catalog.UpdateMeta(ctx, rec.ID, rec.Engine, m); err != nil {
			return fail(err)
		}
	}
	out, _, err := e.Catalog.Finalize(ctx, rec.ID, backup.StatusVerifying, size, sha, rec.ManifestURI, e.now())
	if err != nil {
		return fail(fmt.Errorf("finalize catalog record: %w", err))
	}
	e.logf("backup %s complete: %d bytes stored (%d plaintext), sha256 %s", rec.ID, size, rec.PlainBytes, sha)
	return out, nil
}

// withdrawManifest removes (best effort) a manifest sidecar written as complete for a record that is
// failing. When the version cannot be deleted (Object Lock), it is superseded by a manifest marked failed.
func (e *Env) withdrawManifest(ctx context.Context, repo *Repository, key, versionID string, manifest backup.Record, lockDays int) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer cancel()
	delErr := repo.Delete(ctx, key, versionID)
	if delErr == nil {
		e.logf("backup %s failed: removed its manifest sidecar %s", manifest.ID, repo.URI(key))
		return
	}
	manifest.Status = backup.StatusFailed
	if _, err := repo.PutJSON(ctx, key, manifest, lockDays); err != nil {
		e.logf("warning: backup %s failed but its manifest sidecar %s still says complete: delete: %v; mark failed: %v",
			manifest.ID, repo.URI(key), delErr, err)
		return
	}
	e.logf("backup %s failed: marked its manifest sidecar %s failed (delete: %v)", manifest.ID, repo.URI(key), delErr)
}

// stream runs the method's tool and stores its output.
// stored is called once the payload is uploaded, before any later step that can fail.
func (e *Env) stream(ctx context.Context, job backup.Job, repo *Repository, key string, enc backup.EncodeOptions,
	stored func(PayloadResult) error) (backup.Meta, PayloadResult, error) {
	var meta backup.Meta
	var inv Invocation
	var err error
	var mongoURI string
	var sourceID string
	var mongoAnchor bson.Timestamp
	switch job.Method {
	case backup.MethodMySQLDump, backup.MethodMariaDBDump:
		tool, ver, flavor, terr := e.mysqlDumpTool(ctx, job)
		if terr != nil {
			return meta, PayloadResult{}, terr
		}
		meta.Details = map[string]string{"tool_version": strings.TrimSpace(ver)}
		if len(job.Conn.Databases) == 0 {
			apps, excluded, aerr := e.allMySQLDatabases(ctx, job.Conn)
			if aerr != nil {
				return meta, PayloadResult{}, aerr
			}
			inv = MySQLDumpAllInvocation(e.Getenv, tool, job.Conn, flavor, apps)
			noteExcluded(meta.Details, excluded)
			e.logf("all databases: %s (left out: %s)", strings.Join(apps, ", "), orDefault(strings.Join(excluded, ", "), "none"))
		} else {
			inv = MySQLDumpInvocation(e.Getenv, tool, job.Conn, flavor)
		}
		if err := addNativeMySQLTLS(&inv, job.Conn, flavor); err != nil {
			return meta, PayloadResult{}, err
		}
	case backup.MethodPGDump:
		inv, err = PGDumpInvocation(e.Getenv, job.Conn, enc.Compress)
		if err == nil {
			inv.Tool = e.pgDumpTool(ctx, job.Conn)
		}
	case backup.MethodPGBaseBackup:
		inv = PGBaseBackupInvocation(e.Getenv, job.Conn)
	case backup.MethodMongodump:
		if mongoURI, err = MongoURI(e.Getenv, job.Conn); err == nil {
			inv, err = MongodumpInvocation(mongoURI, job.Conn)
		}
		if err == nil {
			err = addNativeMongoTLS(&inv, job.Conn)
		}
	case backup.MethodMydumper:
		if job.Conn.TLSMode != "" {
			return meta, PayloadResult{}, errors.New("mydumper cannot enforce the saved TLS policy")
		}
		return e.streamMydumper(ctx, job, repo, key, enc, stored)
	default:
		return meta, PayloadResult{}, fmt.Errorf("unsupported method %q", job.Method)
	}
	if err != nil {
		return meta, PayloadResult{}, err
	}
	switch job.Method {
	case backup.MethodMySQLDump, backup.MethodPGBaseBackup:
		sourceID = e.pitrSourceIdentity(ctx, job)
	}
	if job.Engine() == backup.EnginePostgres {
		if err := addNativePGTLS(&inv, job.Conn); err != nil {
			return meta, PayloadResult{}, err
		}
	}
	captureMongo := job.Method == backup.MethodMongodump && len(job.Conn.Databases) == 0 && job.LogArchive
	var mongoClient *mongo.Client
	var mongoTerm int64
	if captureMongo {
		mongoClient, err = connectBackupMongo(mongoURI, job.Conn)
		if err != nil {
			return meta, PayloadResult{}, err
		}
		defer mongoClient.Disconnect(context.WithoutCancel(ctx))
		sourceID, mongoTerm, _, err = mongoHistory(ctx, mongoClient)
		if err != nil {
			return meta, PayloadResult{}, err
		}
	}
	inv.HideEnv = connSecretEnv(job)
	proc, err := Start(ctx, e.Getenv, inv, nil, e.Log)
	if err != nil {
		return meta, PayloadResult{}, err
	}
	defer proc.Close()
	counted, stopProgress := e.trackProgress(ctx, filepath.Base(inv.Tool), proc)
	defer stopProgress()
	tap := &headTap{r: counted, max: 4 << 20}
	var output io.Reader = tap
	var archiveResult chan error
	var archiveInput *io.PipeReader
	if captureMongo {
		input, write := io.Pipe()
		archiveInput = input
		defer archiveInput.Close()
		output = archiveInput
		archiveResult = make(chan error, 1)
		go func() {
			var err error
			mongoAnchor, err = streamMongoArchive(tap, write, bson.Timestamp{}, nil)
			_ = write.CloseWithError(err)
			archiveResult <- err
		}()
	}
	res, err := repo.StorePayload(ctx, key, output, enc, job.Retention.LockDays, job.BandwidthKBps)
	if archiveResult != nil {
		if err != nil {
			_ = archiveInput.Close()
			_ = proc.Close()
		}
		if parseErr := <-archiveResult; err == nil {
			err = parseErr
		}
	}

	if err != nil {
		return meta, res, err
	}
	if err := stored(res); err != nil {
		return meta, res, err
	}
	if err := proc.Wait(); err != nil {
		return meta, res, err
	}
	if meta.Details == nil {
		meta.Details = map[string]string{}
	}
	if captureMongo {
		if err := awaitMongoCommit(ctx, mongoClient, sourceID, mongoTerm, mongoAnchor); err != nil {
			return meta, res, err
		}
		meta.Details["source_identity"] = sourceID
		meta.Details["oplog_boundary"] = "embedded-v1"
		meta.EndPosition.OplogTS = FormatOplogTS(mongoAnchor)
		meta.Position.OplogTS = meta.EndPosition.OplogTS
	} else if sourceID != "" && sourceID == e.pitrSourceIdentity(ctx, job) {
		meta.Details["source_identity"] = sourceID
	}

	switch job.Method {
	case backup.MethodMySQLDump, backup.MethodMariaDBDump:
		meta.Position = ParseMySQLDumpHeader(tap.buf.Bytes())
		if meta.Position.GTIDSet == "" && meta.Position.BinlogFile == "" {
			e.logf("warning: the dump contains no binlog position (binary logging disabled?); it cannot anchor point-in-time recovery")
		} else {
			e.logf("dump header: %s", describePosition(meta.Position))
		}
	case backup.MethodPGBaseBackup:
		start, end, tl := ParsePGBaseBackupLog(proc.rawStderr())
		meta.Position, meta.EndPosition = start, end
		if tl != "" {
			meta.Details["timeline"] = tl
		}
	}
	if meta.Details["objects"] == "" && meta.Details["objects_truncated"] == "" {
		if objs := e.queryBackupObjects(ctx, job, mongoURI); len(objs) > 0 {
			storeBackupObjects(meta.Details, objs)
		}
	}
	return meta, res, nil
}

func orDefault(s, def string) string {
	if s == "" {
		return def
	}
	return s
}

// describePosition is a one-line description of a backup's log position.
func describePosition(p backup.Position) string {
	var parts []string
	if p.BinlogFile != "" {
		parts = append(parts, fmt.Sprintf("binlog %s:%d", p.BinlogFile, p.BinlogPos))
	}
	if p.GTIDSet != "" {
		g := p.GTIDSet
		if len(g) > 200 {
			g = g[:200] + "..."
		}
		parts = append(parts, "GTID "+g)
	}
	if p.LSN != "" {
		parts = append(parts, "LSN "+p.LSN)
	}
	if p.OplogTS != "" {
		parts = append(parts, "oplog "+p.OplogTS)
	}
	return strings.Join(parts, ", ")
}

func storeBackupObjects(details map[string]string, objs []string) {
	if len(objs) == 0 {
		return
	}
	if len(objs) > 1000 {
		details["objects_truncated"] = "1"
		return
	}
	joined := strings.Join(objs, ",")
	if len(joined) > 64*1024 {
		details["objects_truncated"] = "1"
		return
	}
	details["objects"] = joined
}

func (e *Env) queryBackupObjects(ctx context.Context, job backup.Job, mongoURI string) []string {
	cctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	switch job.Method {
	case backup.MethodMySQLDump, backup.MethodMariaDBDump:
		if len(job.Conn.Databases) != 1 {
			return nil
		}
		db, err := openBackupMySQL(e.Getenv, job.Conn)
		if err != nil {
			return nil
		}
		defer db.Close()
		rows, err := db.QueryContext(cctx, "SELECT TABLE_NAME FROM information_schema.TABLES WHERE TABLE_SCHEMA = ? AND TABLE_TYPE = 'BASE TABLE' ORDER BY TABLE_NAME", job.Conn.Databases[0])
		if err != nil {
			return nil
		}
		defer rows.Close()
		var tables []string
		for rows.Next() {
			var t string
			if err := rows.Scan(&t); err == nil && t != "" {
				tables = append(tables, t)
			}
		}
		return tables

	case backup.MethodPGDump:
		dbName := "postgres"
		if len(job.Conn.Databases) > 0 && job.Conn.Databases[0] != "" {
			dbName = job.Conn.Databases[0]
		}
		c, err := connectBackupPGX(cctx, e.Getenv, job.Conn, dbName)
		if err != nil {
			return nil
		}
		defer c.Close(context.Background())
		rows, err := c.Query(cctx, "SELECT CASE WHEN schemaname = 'public' THEN tablename ELSE schemaname || '.' || tablename END FROM pg_tables WHERE schemaname NOT IN ('pg_catalog', 'information_schema') ORDER BY schemaname, tablename")
		if err != nil {
			return nil
		}
		defer rows.Close()
		tables, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			return nil
		}
		return tables

	case backup.MethodMongodump:
		if len(job.Conn.Databases) != 1 {
			return nil
		}
		if mongoURI == "" {
			var err error
			mongoURI, err = MongoURI(e.Getenv, job.Conn)
			if err != nil {
				return nil
			}
		}
		client, err := connectBackupMongo(mongoURI, job.Conn)
		if err != nil {
			return nil
		}
		defer client.Disconnect(context.Background())
		colls, err := client.Database(job.Conn.Databases[0]).ListCollectionNames(cctx, bson.M{})
		if err != nil {
			return nil
		}
		var filtered []string
		for _, c := range colls {
			if !strings.HasPrefix(c, "system.") {
				filtered = append(filtered, c)
			}
		}
		sort.Strings(filtered)
		return filtered
	}
	return nil
}

func (e *Env) streamMydumper(ctx context.Context, job backup.Job, repo *Repository, key string, enc backup.EncodeOptions,
	stored func(PayloadResult) error) (backup.Meta, PayloadResult, error) {
	var meta backup.Meta
	conn := job.Conn
	if len(conn.Databases) == 0 {
		// All databases: the application databases found now (mydumper alone would also dump mysql, sys...).
		apps, excluded, err := e.allMySQLDatabases(ctx, conn)
		if err != nil {
			return meta, PayloadResult{}, err
		}
		conn.Databases = apps
		meta.Details = map[string]string{}
		noteExcluded(meta.Details, excluded)
	}
	for _, d := range conn.Databases {
		if strings.Contains(d, ",") {
			return meta, PayloadResult{}, fmt.Errorf("mydumper cannot back up database %q: its name contains a comma (mydumper takes a comma-delimited list); use mysqldump", d)
		}
	}
	inv := MydumperInvocation(e.Getenv, conn)
	inv.HideEnv = connSecretEnv(job)
	proc, err := Start(ctx, e.Getenv, inv, nil, e.Log)
	if err != nil {
		return meta, PayloadResult{}, err
	}
	defer proc.Close()
	_, _ = io.Copy(io.Discard, proc)
	if err := proc.Wait(); err != nil {
		return meta, PayloadResult{}, err
	}
	out := filepath.Join(proc.Dir(), "out")
	md, _ := os.ReadFile(filepath.Join(out, "metadata"))
	meta.Position = ParseMydumperMetadata(string(md))
	tarStream, _, err := backup.OpenArtifact(ctx, out)
	if err != nil {
		return meta, PayloadResult{}, err
	}
	defer tarStream.Close()
	res, err := repo.StorePayload(ctx, key, tarStream, enc, job.Retention.LockDays, job.BandwidthKBps)
	if err == nil {
		err = stored(res)
	}
	return meta, res, err
}

// allMySQLDatabases resolves "all databases" of a MySQL/MariaDB job when it runs: the application databases
// of the server (new ones included) and the ones left out (server schemas, cluster metadata, Strand's own;
// backup.SplitMySQLDatabases).
func (e *Env) allMySQLDatabases(ctx context.Context, c backup.ConnSpec) (apps, excluded []string, err error) {
	db, err := openBackupMySQL(e.Getenv, c)
	if err != nil {
		return nil, nil, fmt.Errorf("list databases: %w", err)
	}
	defer db.Close()
	cctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	apps, excluded, err = backup.SplitMySQLDatabases(cctx, db)
	if err != nil {
		return nil, nil, fmt.Errorf("list databases: %w", err)
	}
	if len(apps) == 0 {
		return nil, nil, fmt.Errorf("no application database to back up: the server has only %s", strings.Join(excluded, ", "))
	}
	return apps, excluded, nil
}

// noteExcluded records in the backup's details the databases "all databases" left out.
func noteExcluded(details map[string]string, excluded []string) {
	var shown []string
	for _, d := range excluded {
		switch strings.ToLower(d) {
		case "information_schema", "performance_schema":
			// never dumped by --all-databases either
		default:
			shown = append(shown, d)
		}
	}
	if len(shown) > 0 {
		details["databases_excluded"] = strings.Join(shown, ",")
	}
}
