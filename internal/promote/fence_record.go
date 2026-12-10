package promote

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"slices"
	"time"
)

// What the PostgreSQL source fence changed on the application roles, kept on the target (table
// _strand_promote_fence, one row per pipeline) so that promote rollback restores exactly that: LOGIN again
// for the roles the fence set NOLOGIN, and nothing for roles that were already NOLOGIN before promote.
// Without the record a rollback only knew the roles repeated on its command line, and logged in again
// roles that had never been allowed to.

// FencedRole is an application role the fence set NOLOGIN, with its rolcanlogin before the first fence.
type FencedRole struct {
	Name     string `json:"name"`
	CanLogin bool   `json:"can_login"`
}

// FenceRecord is the role record of one pipeline's fence. Lifted: a rollback restored the roles; the next
// fence starts a new record.
type FenceRecord struct {
	Roles  []FencedRole `json:"roles"`
	Lifted bool         `json:"lifted,omitempty"`
}

// role returns the recorded role named name.
func (r *FenceRecord) role(name string) (FencedRole, bool) {
	if r == nil {
		return FencedRole{}, false
	}
	i := slices.IndexFunc(r.Roles, func(f FencedRole) bool { return f.Name == name })
	if i < 0 {
		return FencedRole{}, false
	}
	return r.Roles[i], true
}

// FenceRecordStore keeps the fence record of a pipeline (on the target, next to _strand_promote).
type FenceRecordStore interface {
	SaveFenceRecord(ctx context.Context, pipelineID string, r FenceRecord) error
	// LoadFenceRecord returns nil when nothing was recorded (promote by an older Strand, or never fenced).
	LoadFenceRecord(ctx context.Context, pipelineID string) (*FenceRecord, error)
}

// FenceRecorder is a source driver that records what its fence changed. Promoter and Rollback hand it
// their state store when that store can keep the record.
type FenceRecorder interface {
	UseFenceRecord(store FenceRecordStore, pipelineID string)
}

// SourceLogins reports what Unfence did with the source application roles (PostgreSQL).
type SourceLogins struct {
	// Restored: roles given LOGIN again.
	Restored []string `json:"restored,omitempty"`
	// KeptNoLogin: roles that were already NOLOGIN before promote, left NOLOGIN.
	KeptNoLogin []string `json:"kept_nologin,omitempty"`
	// Unknown: no fence record (promote by an older Strand) and no --source-app-roles: roles the fence set
	// NOLOGIN, if any, are still NOLOGIN.
	Unknown bool `json:"unknown,omitempty"`
}

// SourceLoginReporter is a source driver whose Unfence restores role logins.
type SourceLoginReporter interface {
	LastSourceLogins() SourceLogins
}

// wireFenceRecord hands store to src when both support the fence record.
func wireFenceRecord(src SourceDriver, store StateStore, pipelineID string) {
	r, ok := src.(FenceRecorder)
	if !ok {
		return
	}
	if rs, ok := store.(FenceRecordStore); ok {
		r.UseFenceRecord(rs, pipelineID)
	}
}

// SaveFenceRecord stores the fence record in memory.
func (m *MemoryStateStore) SaveFenceRecord(ctx context.Context, pipelineID string, r FenceRecord) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.fences == nil {
		m.fences = map[string]FenceRecord{}
	}
	r.Roles = slices.Clone(r.Roles)
	m.fences[pipelineID] = r
	return nil
}

// LoadFenceRecord returns the fence record kept in memory (nil if none).
func (m *MemoryStateStore) LoadFenceRecord(ctx context.Context, pipelineID string) (*FenceRecord, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	r, ok := m.fences[pipelineID]
	if !ok {
		return nil, nil
	}
	r.Roles = slices.Clone(r.Roles)
	return &r, nil
}

func (s *DBStateStore) ensureFenceTable(ctx context.Context) error {
	q := `CREATE TABLE IF NOT EXISTS _strand_promote_fence (
		pipeline_id VARCHAR(64) PRIMARY KEY,
		record JSON NOT NULL,
		updated_at TIMESTAMP NOT NULL
	)`
	if s.isPostgres() {
		q = `CREATE TABLE IF NOT EXISTS _strand_promote_fence (
			pipeline_id VARCHAR(64) PRIMARY KEY,
			record JSONB NOT NULL,
			updated_at TIMESTAMPTZ NOT NULL
		)`
	}
	_, err := s.db.ExecContext(ctx, q)
	return err
}

// SaveFenceRecord stores (replaces) the fence record of the pipeline.
func (s *DBStateStore) SaveFenceRecord(ctx context.Context, pipelineID string, r FenceRecord) error {
	if err := s.ensureFenceTable(ctx); err != nil {
		return fmt.Errorf("ensure _strand_promote_fence table: %w", err)
	}
	raw, err := json.Marshal(r)
	if err != nil {
		return err
	}
	q := `REPLACE INTO _strand_promote_fence (pipeline_id, record, updated_at) VALUES (?, ?, ?)`
	if s.isPostgres() {
		q = `INSERT INTO _strand_promote_fence (pipeline_id, record, updated_at) VALUES ($1, $2, $3)
			ON CONFLICT (pipeline_id) DO UPDATE SET record = EXCLUDED.record, updated_at = EXCLUDED.updated_at`
	}
	if _, err := s.db.ExecContext(ctx, q, pipelineID, raw, time.Now().UTC()); err != nil {
		return fmt.Errorf("save _strand_promote_fence: %w", err)
	}
	return nil
}

// LoadFenceRecord reads the fence record; nil when there is none (also when the table does not exist).
func (s *DBStateStore) LoadFenceRecord(ctx context.Context, pipelineID string) (*FenceRecord, error) {
	q := `SELECT record FROM _strand_promote_fence WHERE pipeline_id = ?`
	if s.isPostgres() {
		q = `SELECT record FROM _strand_promote_fence WHERE pipeline_id = $1`
	}
	var raw []byte
	err := s.db.QueryRowContext(ctx, q, pipelineID).Scan(&raw)
	if err == sql.ErrNoRows || (err != nil && isMissingTableErr(err)) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read _strand_promote_fence: %w", err)
	}
	var r FenceRecord
	if err := json.Unmarshal(raw, &r); err != nil {
		return nil, fmt.Errorf("decode _strand_promote_fence: %w", err)
	}
	return &r, nil
}
