package pipeline

import (
	"context"
	"database/sql"
	"fmt"
	"regexp"
	"slices"
	"sort"
	"strings"
	"time"

	"strand/internal/exitcode"
	"strand/internal/model"
	"strand/internal/rowkey"
)

// spec: 02 §12 — "P1–P2: gặp DDL trên bảng thuộc pipeline thì dừng với mã schema_change_pending.
// resume chỉ chạy tiếp khi schema ở target đã khớp."

var (
	ddlIdent       = "(`[^`]+`|[A-Za-z0-9_$]+)(?:\\s*\\.\\s*(`[^`]+`|[A-Za-z0-9_$]+))?"
	reCreateTable  = regexp.MustCompile(`(?is)^\s*(?:/\*.*?\*/\s*)?create\s+table\s+(?:if\s+not\s+exists\s+)?` + ddlIdent)
	reRenameTable  = regexp.MustCompile(`(?is)^\s*(?:/\*.*?\*/\s*)?rename\s+tables?\s+(.+)$`)
	reRenamePair   = regexp.MustCompile(`(?is)` + ddlIdent + `\s+to\s+` + ddlIdent)
	reAlterRename  = regexp.MustCompile(`(?is)^\s*(?:/\*.*?\*/\s*)?alter\s+table\s+` + ddlIdent + `\s+rename\s+(?:to\s+|as\s+)?` + ddlIdent)
	mysqlDDLLexeme = regexp.MustCompile(`(?s)/\*.*?\*/|--(?:[ \t\f\v][^\r\n]*|\r?\n|$)|#[^\r\n]*|` +
		`'(?:\\.|''|[^'\\])*'|"(?:\\.|""|[^"\\])*"|` + "`(?:``|[^`])*`" + `|[\p{L}\p{N}_$]+|\S`)
)

func unquoteIdent(s string) string { return strings.Trim(strings.TrimSpace(s), "`") }

// qualify ghép (a, b) từ regex thành TableID: "a.b" hoặc "b" với schema mặc định.
func qualify(a, b, defSchema string) model.TableID {
	if b != "" {
		return model.TableID{Schema: unquoteIdent(a), Table: unquoteIdent(b)}
	}
	return model.TableID{Schema: defSchema, Table: unquoteIdent(a)}
}

// ddlNewTables trả về các bảng mà DDL tạo ra hoặc đổi tên thành (CREATE TABLE, RENAME TABLE, ALTER … RENAME).
// CREATE TEMPORARY TABLE không khớp (không ghi row vào binlog ở chế độ ROW).
func ddlNewTables(ddl, defSchema string) (created, renamedTo []model.TableID) {
	if m := reCreateTable.FindStringSubmatch(ddl); m != nil {
		created = append(created, qualify(m[1], m[2], defSchema))
	}
	if m := reRenameTable.FindStringSubmatch(ddl); m != nil {
		for _, pm := range reRenamePair.FindAllStringSubmatch(m[1], -1) {
			renamedTo = append(renamedTo, qualify(pm[3], pm[4], defSchema))
		}
	}
	if m := reAlterRename.FindStringSubmatch(ddl); m != nil {
		renamedTo = append(renamedTo, qualify(m[3], m[4], defSchema))
	}
	return created, renamedTo
}

// isDDLIdentByte: byte có thể nằm trong định danh MySQL không quote (ASCII chữ, số, '_', '$').
// Byte khác (kể cả byte UTF-8 không phải ASCII) coi như ranh giới: thà khớp thừa còn hơn bỏ sót.
func isDDLIdentByte(c byte) bool {
	return c == '_' || c == '$' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
}

// ddlMentionsTable: q (DDL chữ thường) có nhắc tới bảng table (chữ thường) như MỘT định danh trọn vẹn
// không: `user`, app.user, `app`.`user`, user( ... khớp; user_id, users, appuser thì không. Đây là
// xấp xỉ an toàn: khớp thừa (tên xuất hiện trong chuỗi/comment/tên cột trùng tên bảng) chấp nhận được,
// không được bỏ sót, nên chỉ xét hai byte kề bên mỗi lần xuất hiện.
func ddlMentionsTable(q, table string) bool {
	if table == "" {
		return false
	}
	for from := 0; from <= len(q)-len(table); {
		i := strings.Index(q[from:], table)
		if i < 0 {
			return false
		}
		i += from
		end := i + len(table)
		if (i == 0 || !isDDLIdentByte(q[i-1])) && (end == len(q) || !isDDLIdentByte(q[end])) {
			return true
		}
		from = i + 1
	}
	return false
}

func mysqlDDLTokens(query string) []string {
	var tokens []string
	for _, token := range mysqlDDLLexeme.FindAllString(query, -1) {
		if body, ok := strings.CutPrefix(token, "/*!"); ok {
			tokens = append(tokens, mysqlDDLTokens(strings.TrimLeft(strings.TrimSuffix(body, "*/"), "0123456789"))...)
		} else if body, ok := strings.CutPrefix(token, "/*M!"); ok {
			tokens = append(tokens, mysqlDDLTokens(strings.TrimLeft(strings.TrimSuffix(body, "*/"), "0123456789"))...)
		} else if !strings.HasPrefix(token, "/*") && !strings.HasPrefix(token, "--") && !strings.HasPrefix(token, "#") {
			tokens = append(tokens, strings.ToLower(token))
		}
	}
	return tokens
}

// MySQL and MariaDB log FK DDL as SQL. Today's schema cannot establish what
// cascade actions were in force at a historical event, even if it matches the
// target now. DROP CONSTRAINT may drop a foreign key on MariaDB.
func mysqlForeignKeyDDL(query string) bool {
	tokens := mysqlDDLTokens(query)
	if len(tokens) < 2 || (tokens[0] != "alter" && tokens[0] != "create") {
		return false
	}
	for i := 1; i < len(tokens); i++ {
		switch tokens[i] {
		case "online", "ignore", "or", "replace", "temporary":
			continue
		case "table":
			for j := i + 1; j+1 < len(tokens); j++ {
				if tokens[j] == "references" || (tokens[j] == "foreign" && tokens[j+1] == "key") ||
					(tokens[j] == "drop" && tokens[j+1] == "constraint") {
					return true
				}
			}
		}
		break
	}
	return false
}

// mysqlForeignKeyDDLTables extracts table names from FK DDL. The second return
// value is false if the operands cannot be resolved safely.
func mysqlForeignKeyDDLTables(query, defSchema string) ([]model.TableID, bool) {
	tokens := mysqlDDLTokens(query)
	var tables []model.TableID
	for i, token := range tokens {
		if token != "table" && token != "references" {
			continue
		}
		j := i + 1
		if token == "table" && j < len(tokens) && tokens[j] == "if" {
			j++
			if j < len(tokens) && tokens[j] == "not" {
				j++
			}
			if j >= len(tokens) || tokens[j] != "exists" {
				return nil, false
			}
			j++
		}
		if j >= len(tokens) || !mysqlDDLIdentifier.MatchString(tokens[j]) {
			return nil, false
		}
		id := model.TableID{Schema: defSchema, Table: unquoteMySQLFK(tokens[j])}
		if j+1 < len(tokens) && tokens[j+1] == "." {
			if j+2 >= len(tokens) || !mysqlDDLIdentifier.MatchString(tokens[j+2]) {
				return nil, false
			}
			id = model.TableID{Schema: id.Table, Table: unquoteMySQLFK(tokens[j+2])}
		}
		tables = append(tables, id)
	}
	return tables, len(tables) != 0
}

var mysqlDDLIdentifier = regexp.MustCompile("^(?:`(?:``|[^`])+`|\"(?:\"\"|[^\"])+\"|[\\p{L}\\p{N}_$]+)$")

func mysqlForeignKeyDDLTouches(tables []model.TableID, table model.TableID) bool {
	for _, id := range tables {
		if strings.EqualFold(table.Table, id.Table) && (id.Schema == "" || strings.EqualFold(table.Schema, id.Schema)) {
			return true
		}
	}
	return false
}

// handleDDL quyết định một Txn DDL: không đụng bảng nào của pipeline thì bỏ qua; có đụng thì chỉ đi
// tiếp khi cột của mọi bảng liên quan ở target đã khớp source (DBA đã áp DDL ở target), và nạp lại
// metadata bảng. Bảng MỚI khớp bộ lọc:
//   - CREATE TABLE: bảng rỗng tại thời điểm tạo, mọi row sau đó đi qua stream → thêm vào pipeline, coi như đã snapshot.
//   - RENAME từ bảng KHÔNG thuộc pipeline: row cũ chưa có ở target → dừng; khởi động lại thì bảng được snapshot.
func (p *Pipeline) handleDDL(ctx context.Context, t *model.Txn) error {
	// P3-02: online DDL của gh-ost/pt-osc (onlineddl.go).
	var oc onlineResult
	if p.filter != nil {
		oc = p.filter.online.classify(t.DDL, t.DDLSchema, p.pipelineTablesIn)
	}
	if oc.Kind == onlineIgnore {
		// DDL chỉ đụng bảng tạm/trigger của tool: không drain, không tạo bảng tạm ở target. Txn rỗng đi tiếp
		// như mọi DDL không liên quan (CP-2: vị trí vẫn được ghi nhận qua noteRouted). Dữ liệu bảng gốc
		// không bị ảnh hưởng: DDL này không đổi schema bảng nào của pipeline.
		p.log.Info("online DDL: ignoring statement on temporary table/trigger", "base", oc.Base.String(), "position", t.SourcePos.Label(), "ddl", t.DDL)
		return nil
	}
	// TRUNCATE is logged as a statement even with ROW binlog format. Matching
	// column definitions say nothing about the rows it removed.
	if p.srcEngine == model.EngineMySQL {
		if m := reTruncate.FindStringSubmatch(stripComments(t.DDL)); m != nil {
			id := qualify(m[1], m[2], t.DDLSchema)
			p.tablesMu.RLock()
			replicated := false
			for table := range p.tables {
				if strings.EqualFold(table.Table, id.Table) && (id.Schema == "" || strings.EqualFold(table.Schema, id.Schema)) {
					replicated = true
					break
				}
			}
			p.tablesMu.RUnlock()
			if replicated {
				return exitcode.New(exitcode.ErrSchemaChangePending, exitcode.NeedsDecision,
					fmt.Sprintf("TRUNCATE on replicated table %s at %s requires resynchronization; checkpoint cannot pass this event", id, t.SourcePos.Label()), nil)
			}
		}
	}
	created, renamedTo := ddlNewTables(t.DDL, t.DDLSchema)
	if oc.Kind == onlineCutover {
		// RENAME t TO _t_del, _t_gho TO t: ALTER trên t. Bảng cũ (_t_del/_t_old) không phải "bảng mới vào pipeline",
		// nên không dừng vì renamedIn; bảng gốc t đã thuộc pipeline nên đi qua so schema + evolveSchema (P3-01).
		p.log.Info("online DDL cut-over detected: treating as a single ALTER on the original table",
			"tool", oc.Tool, "table", oc.Base.String(), "old", oc.OldName.Table, "new", oc.NewName.Table, "position", t.SourcePos.Label())
		kept := renamedTo[:0]
		for _, id := range renamedTo {
			if id != oc.OldName {
				kept = append(kept, id)
			}
		}
		renamedTo = kept
	}
	affected := map[model.TableID]bool{}
	newCreated := map[model.TableID]bool{}
	q := strings.ToLower(t.DDL)
	p.tablesMu.RLock()
	fkDDL := p.srcEngine == model.EngineMySQL && mysqlForeignKeyDDL(t.DDL)
	if fkDDL {
		tables, resolved := mysqlForeignKeyDDLTables(t.DDL, t.DDLSchema)
		for id := range p.tables {
			if !resolved || mysqlForeignKeyDDLTouches(tables, id) {
				affected[id] = true
			}
		}
	} else {
		for id := range p.tables {
			if ddlMentionsTable(q, strings.ToLower(id.Table)) {
				affected[id] = true
			}
		}
	}
	p.tablesMu.RUnlock()
	for _, id := range created {
		if p.filter.Included(id) && p.table(id) == nil {
			affected[id] = true
			newCreated[id] = true
		}
	}
	var renamedIn []model.TableID
	for _, id := range renamedTo {
		if p.filter.Included(id) && p.table(id) == nil {
			affected[id] = true
			renamedIn = append(renamedIn, id)
		}
	}
	if len(newCreated) > 0 {
		// review R10: bảng mới không được trùng tên đích với một bảng đã thuộc pipeline (vd a.t1→a.t2 rồi
		// CREATE TABLE a.t2) — kiểm trước khi tạo gì ở target.
		// Tên đích được giữ (cả với snapshot add đang chạy) tới khi xử lý DDL xong.
		joining := make([]model.TableID, 0, len(newCreated))
		for id := range newCreated {
			joining = append(joining, id)
		}
		unreserve, err := p.reserveTargets(joining)
		if err != nil {
			return err
		}
		defer unreserve()
	}
	if len(affected) == 0 {
		return nil
	}
	// Router đang giữ routeMu: chờ mọi Txn đã nhận (theo schema cũ) commit xong trước khi so schema và
	// nạp lại metadata, để không Txn cũ nào bị apply theo metadata mới.
	if !p.drain(10 * time.Minute) {
		if err := p.failed(); err != nil {
			return err
		}
		return fmt.Errorf("DDL at %s: pipeline did not drain", t.SourcePos.Label())
	}
	// DROP TABLE on a pipeline table: the rows on the target were removed on the source. Comparing schemas is
	// not enough: the source may already have the table again (DROP then CREATE with the same columns), and
	// the target would keep the old rows. Stop until the table is dropped on the target too.
	if dropped := p.droppedPipelineTables(t); len(dropped) > 0 {
		for _, id := range dropped {
			tid := p.filter.Target(id)
			exists, err := p.targetTableExists(ctx, tid)
			if err != nil {
				return err
			}
			if exists {
				return exitcode.New(exitcode.ErrSchemaChangePending, exitcode.NeedsDecision,
					fmt.Sprintf("DDL at %s drops pipeline table %s on the source; %s still exists on the target with the old rows. "+
						"Drop %s on the target (or exclude %s in tables.exclude to keep it), then resume. DDL: %q",
						t.SourcePos.Label(), id, tid, tid, id, t.DDL), nil)
			}
		}
		// Dropped on both sides: the table leaves the pipeline. A later CREATE TABLE brings it back as a new table.
		p.tablesMu.Lock()
		for _, id := range dropped {
			delete(p.tables, id)
			delete(affected, id)
		}
		p.tablesMu.Unlock()
		for _, id := range dropped {
			if p.conv != nil {
				p.conv.forget(id)
			}
			p.log.Info("pipeline table dropped on source and target leaves the pipeline", "table", id.String(), "position", t.SourcePos.Label())
		}
	}
	if p.dstEngine == model.EnginePG && fkDDL {
		return exitcode.New(exitcode.ErrSchemaChangePending, exitcode.NeedsDecision,
			fmt.Sprintf("foreign-key DDL at %s may change cross-engine cascade behavior; checkpoint cannot pass this event. Start a new pipeline from a consistent seed after the change. DDL: %q", t.SourcePos.Label(), t.DDL), nil)
	}
	if p.srcEngine == model.EngineMySQL && p.dstEngine == model.EngineMySQL {
		if fkDDL {
			return exitcode.New(exitcode.ErrSchemaChangePending, exitcode.NeedsDecision,
				fmt.Sprintf("foreign-key DDL at %s may change historical cascade behavior; checkpoint cannot pass this event. Start a new pipeline from a consistent seed taken after the change. DDL: %q",
					t.SourcePos.Label(), t.DDL), nil)
		}
		var joining []model.TableID
		for id := range newCreated {
			joining = append(joining, id)
		}
		joining = append(joining, renamedIn...)
		plan, err := p.planMySQLCascade(ctx, joining...)
		if err != nil {
			return err
		}
		if !slices.Equal(p.cascade.signatures, plan.signatures) {
			return exitcode.New(exitcode.ErrSchemaChangePending, exitcode.NeedsDecision,
				fmt.Sprintf("cascading foreign-key rules changed at %s; checkpoint cannot pass this DDL", t.SourcePos.Label()), nil)
		}
	}

	ids := make([]model.TableID, 0, len(affected))
	for id := range affected {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i].String() < ids[j].String() })

	if p.cfg.Bootstrap.CreateSchemaAuto() && len(newCreated) > 0 {
		var newIDs []model.TableID
		for _, id := range ids {
			if newCreated[id] {
				newIDs = append(newIDs, id)
			}
		}
		if err := p.createAtDDL(ctx, t, newIDs); err != nil {
			return err
		}
	}
	collect := func() ([]string, error) {
		var diffs []string
		for _, id := range ids {
			d, err := p.schemaDiff(ctx, id)
			if err != nil {
				return nil, err
			}
			if d != "" {
				diffs = append(diffs, d)
			}
		}
		return diffs, nil
	}
	diffs, err := collect()
	if err != nil {
		return err
	}
	// P3-01: so cả những khác biệt schemaDiff không thấy (kiểu PG, index): cộng thêm → áp tự động lên target;
	// phá hủy (hoặc additive=pause) → ghi _strand_schema_change rồi dừng chờ `strand schema approve`.
	// Không phân loại được → rơi về hành vi cũ (dừng nếu cột lệch).
	diffs, err = evolveUntilSettled(diffs, collect, func(hasDiff bool) (bool, error) {
		return p.evolveSchema(ctx, t, ids, hasDiff)
	})
	if err != nil {
		return err
	}
	if len(diffs) > 0 {
		return exitcode.New(exitcode.ErrSchemaChangePending, exitcode.NeedsDecision,
			fmt.Sprintf("DDL at %s changes pipeline table(s) and the target schema does not match yet: %s. "+
				"Apply the change on the target, then resume. DDL: %q", t.SourcePos.Label(), strings.Join(diffs, "; "), t.DDL), nil)
	}
	p.resolveSchemaChanges(ctx, t)
	if oc.Kind == onlineCutover {
		p.log.Info("online DDL cut-over processed at barrier", "table", oc.Base.String(), "position", t.SourcePos.Label())
	}
	if len(renamedIn) > 0 {
		names := make([]string, len(renamedIn))
		for i, id := range renamedIn {
			names[i] = id.String()
		}
		return exitcode.New(exitcode.ErrSchemaChangePending, exitcode.NeedsDecision,
			fmt.Sprintf("DDL at %s renames a table that was not replicated into the pipeline filter (%s): its existing rows are not on the target. "+
				"Restart strand to snapshot it (or exclude it in tables.exclude). DDL: %q", t.SourcePos.Label(), strings.Join(names, ", "), t.DDL), nil)
	}
	// Schema khớp: nạp lại metadata (cột, PK, unique, FK) của các bảng liên quan.
	for _, id := range ids {
		one, err := newTableFilter([]string{id.String()}, nil, p.cfg.Tables.Rename)
		if err != nil {
			return err
		}
		metas, err := p.loadTables(ctx, one)
		if err != nil {
			return err
		}
		m := metas[id]
		if p.conv != nil {
			if m == nil {
				p.conv.forget(id)
			} else if err := p.conv.load(ctx, p.src, id); err != nil {
				return err
			}
		}
		if m != nil {
			// Schema target vừa khớp (hoặc vừa được tạo): đọc lại cột generated ở target.
			if err := p.loadTargetGenerated(ctx, map[model.TableID]*tableMeta{id: m}); err != nil {
				return err
			}
		}
		if m != nil && len(m.PK) == 0 {
			// DDL vừa bỏ PK / unique index đang làm khóa (hoặc đổi cột sang nullable): coi như bỏ PK.
			return exitcode.New(exitcode.ErrMissingPK, exitcode.NeedsDecision,
				fmt.Sprintf("DDL at %s left table %s without a usable row key; replication of it cannot continue.\n%s",
					t.SourcePos.Label(), id, rowkey.Suggest(p.suggestInput(ctx, id, m))), nil)
		}
		if m != nil && p.table(id) == nil {
			// Bảng mới vào pipeline qua DDL: cùng kiểm tra như lúc khởi động và snapshot add.
			if err := p.checkAdmission(ctx, []model.TableID{id}); err != nil {
				return exitcode.New(exitcode.ErrSchemaChangePending, exitcode.NeedsDecision,
					fmt.Sprintf("DDL at %s brings table %s into the pipeline but it cannot be replicated: %s. "+
						"Fix the target (or add the table to tables.exclude), then resume. DDL: %q", t.SourcePos.Label(), id, err.Error(), t.DDL), err)
			}
		}
		if prev := p.table(id); prev != nil && m != nil && prev.KeyName != "" && (prev.KeyName != m.KeyName || strings.Join(prev.PK, ",") != strings.Join(m.PK, ",")) {
			p.log.Warn("row key of table changed by DDL", "table", id.String(), "from", keyLabel(prev), "to", keyLabel(m))
		}
		p.tablesMu.Lock()
		if m == nil {
			delete(p.tables, id) // bảng đã bị DROP/RENAME đi ở source
		} else {
			p.tables[id] = m
		}
		p.tablesMu.Unlock()
		if m == nil {
			continue
		}
		for _, w := range p.writers {
			setWriterKey(w, p.filter.Target(id), m)
		}
		if newCreated[id] {
			if err := p.state.SetDone(id.String(), true); err != nil {
				return err
			}
			p.log.Info("new table created on source joins the pipeline", "table", id.String(), "position", t.SourcePos.Label())
		}
	}
	return nil
}

// droppedPipelineTables: the pipeline tables a MySQL DROP TABLE statement names. DROP TEMPORARY TABLE is
// ignored (a temporary table is not replicated). A list that cannot be parsed counts every pipeline table it
// mentions: stopping for nothing is better than keeping rows the source dropped.
func (p *Pipeline) droppedPipelineTables(t *model.Txn) []model.TableID {
	if p.srcEngine != model.EngineMySQL {
		return nil
	}
	q := stripComments(t.DDL)
	m := reDropTable.FindStringSubmatch(q)
	if m == nil || reDropTemporary.MatchString(q) {
		return nil
	}
	var named []model.TableID
	parsed := true
	for _, part := range strings.Split(m[1], ",") {
		im := reIdentOnly.FindStringSubmatch(part)
		if im == nil {
			parsed = false
			break
		}
		named = append(named, qualify(im[1], im[2], t.DDLSchema))
	}
	lq := strings.ToLower(q)
	p.tablesMu.RLock()
	defer p.tablesMu.RUnlock()
	var out []model.TableID
	for id := range p.tables {
		hit := false
		if parsed {
			for _, n := range named {
				if strings.EqualFold(n.Table, id.Table) && strings.EqualFold(n.Schema, id.Schema) {
					hit = true
					break
				}
			}
		} else {
			hit = ddlMentionsTable(lq, strings.ToLower(id.Table))
		}
		if hit {
			out = append(out, id)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].String() < out[j].String() })
	return out
}

// targetTableExists: tid exists on the target.
func (p *Pipeline) targetTableExists(ctx context.Context, tid model.TableID) (bool, error) {
	read := tableColumns
	if p.dstEngine == model.EnginePG {
		read = pgColumns
	}
	_, ok, err := read(ctx, p.dst, tid)
	if err != nil {
		return false, fmt.Errorf("read target schema of %s: %w", tid, err)
	}
	return ok, nil
}

// maxEvolveRounds: số lần tối đa so/áp schema tại một barrier DDL.
const maxEvolveRounds = 5

// evolveUntilSettled chạy evolve rồi so lại schema cho tới khi không còn gì để áp. Schema source được đọc
// lúc xử lý (không phải tại vị trí DDL), nên source có thể đã nhận DDL tiếp theo giữa lúc lập kế hoạch và
// lúc so lại: một vòng không đủ (ví dụ hai ALTER liên tiếp → báo lệch giả, exit 10). Mỗi vòng chỉ áp thay
// đổi cộng thêm (phá hủy thì evolve trả lỗi chờ duyệt), nên lặp lại vẫn an toàn; giới hạn số vòng để
// không quay mãi khi source đổi liên tục.
func evolveUntilSettled(diffs []string, collect func() ([]string, error), evolve func(hasDiff bool) (bool, error)) ([]string, error) {
	for round := 0; round < maxEvolveRounds; round++ {
		changed, err := evolve(len(diffs) > 0)
		if err != nil {
			return nil, err
		}
		if !changed {
			return diffs, nil
		}
		if diffs, err = collect(); err != nil {
			return nil, err
		}
		if len(diffs) == 0 {
			return nil, nil
		}
	}
	return diffs, nil
}

// schemaDiff so cột (tên, kiểu, NULL) của bảng ở source và ở target theo thứ tự. Bảng không còn ở
// source thì target cũng không được còn. Trả "" khi khớp.
func (p *Pipeline) schemaDiff(ctx context.Context, id model.TableID) (string, error) {
	msg, _, err := p.schemaDiffInfo(ctx, id)
	return msg, err
}

// schemaDiffInfo như schemaDiff, kèm bothExist: bảng có ở cả source và target (chỉ khi đó mới so/áp được ALTER).
func (p *Pipeline) schemaDiffInfo(ctx context.Context, id model.TableID) (msg string, bothExist bool, err error) {
	readSrc := tableColumns
	if p.srcEngine == model.EnginePG {
		readSrc = pgColumns
	}
	srcCols, srcOK, err := readSrc(ctx, p.src, id)
	if err != nil {
		return "", false, fmt.Errorf("read source schema of %s: %w", id, err)
	}
	tid := p.filter.Target(id)
	readDst := tableColumns
	if p.dstEngine == model.EnginePG {
		readDst = pgColumns
		if p.srcEngine == model.EngineMySQL {
			// MySQL→PG: kiểu cột khác nhau theo typemap, chỉ so tên cột theo thứ tự.
			for i, c := range srcCols {
				srcCols[i], _, _ = strings.Cut(c, " ")
			}
		}
	}
	dstCols, dstOK, err := readDst(ctx, p.dst, tid)
	if err != nil {
		return "", false, fmt.Errorf("read target schema of %s: %w", tid, err)
	}
	if srcOK && dstOK && p.srcEngine == model.EngineMySQL && p.dstEngine == model.EngineMySQL {
		if dstCols, err = withoutTargetGIPKColumn(ctx, p.src, p.dst, id, tid, srcCols, dstCols); err != nil {
			return "", false, err
		}
	}
	switch {
	case !srcOK && !dstOK:
		return "", false, nil
	case !srcOK:
		return fmt.Sprintf("%s no longer exists on source but %s still exists on target", id, tid), false, nil
	case !dstOK:
		return fmt.Sprintf("%s does not exist on target", tid), false, nil
	}
	if p.dstEngine == model.EnginePG {
		// PG: ADD COLUMN chỉ nối cuối nên không so thứ tự cột (writer ghi theo tên cột).
		sort.Strings(srcCols)
		sort.Strings(dstCols)
	}
	if strings.Join(srcCols, ", ") != strings.Join(dstCols, ", ") {
		return fmt.Sprintf("%s columns differ: source (%s) vs target (%s)", id, strings.Join(srcCols, ", "), strings.Join(dstCols, ", ")), true, nil
	}
	return "", true, nil
}

// withoutTargetGIPKColumn drops the target's generated invisible primary key column (`my_row_id` from
// sql_generate_invisible_primary_key=ON) from dstCols when the source table has no primary key and no column
// of that name: the key belongs to the target only, so it is not a column difference.
func withoutTargetGIPKColumn(ctx context.Context, src, dst *sql.DB, id, tid model.TableID, srcCols, dstCols []string) ([]string, error) {
	const gipk = "my_row_id"
	for _, c := range srcCols {
		if n, _, _ := strings.Cut(c, " "); strings.EqualFold(n, gipk) {
			return dstCols, nil
		}
	}
	var generated, pkCols int
	if err := dst.QueryRowContext(ctx, `SELECT
		(SELECT COUNT(*) FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND COLUMN_NAME = 'my_row_id'
		   AND LOWER(COLUMN_TYPE) = 'bigint unsigned' AND IS_NULLABLE = 'NO' AND LOWER(EXTRA) = 'auto_increment invisible'),
		(SELECT COUNT(*) FROM information_schema.STATISTICS WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND INDEX_NAME = 'PRIMARY')`,
		tid.Schema, tid.Table, tid.Schema, tid.Table).Scan(&generated, &pkCols); err != nil {
		return nil, fmt.Errorf("inspect invisible primary key on %s: %w", tid, err)
	}
	if generated != 1 || pkCols != 1 {
		return dstCols, nil
	}
	var srcPK int
	if err := src.QueryRowContext(ctx, `SELECT COUNT(*) FROM information_schema.STATISTICS
		WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND INDEX_NAME = 'PRIMARY'`, id.Schema, id.Table).Scan(&srcPK); err != nil {
		return nil, fmt.Errorf("inspect source primary key of %s: %w", id, err)
	}
	if srcPK != 0 {
		return dstCols, nil
	}
	out := make([]string, 0, len(dstCols))
	for _, c := range dstCols {
		if n, _, _ := strings.Cut(c, " "); n != gipk {
			out = append(out, c)
		}
	}
	return out, nil
}

func tableColumns(ctx context.Context, db *sql.DB, id model.TableID) ([]string, bool, error) {
	rows, err := db.QueryContext(ctx, `
		SELECT COLUMN_NAME, LOWER(COLUMN_TYPE), IS_NULLABLE FROM information_schema.COLUMNS
		 WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? ORDER BY ORDINAL_POSITION`, id.Schema, id.Table)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()
	var cols []string
	for rows.Next() {
		var n, typ, null string
		if err := rows.Scan(&n, &typ, &null); err != nil {
			return nil, false, err
		}
		c := n + " " + normalizeColumnType(typ)
		if null == "NO" {
			c += " not null"
		}
		cols = append(cols, c)
	}
	return cols, len(cols) > 0, rows.Err()
}

var intDisplayWidth = regexp.MustCompile(`^(tinyint|smallint|mediumint|int|integer|bigint)\(\d+\)`)

// normalizeColumnType bỏ độ rộng hiển thị của kiểu số nguyên trước khi so schema nguồn/đích: MySQL ≤ 8.0.18
// (nguồn 5.5–5.7) báo "bigint(20)", "int(11)", còn 8.0.19+ báo "bigint", "int" — cùng một kiểu. Giữ nguyên
// tinyint(1) (8.0 vẫn hiển thị, thường mang nghĩa BOOLEAN) và cột ZEROFILL (độ rộng có nghĩa). year(4) → year.
func normalizeColumnType(t string) string {
	if strings.Contains(t, "zerofill") || strings.HasPrefix(t, "tinyint(1)") {
		return t
	}
	if strings.HasPrefix(t, "year(4)") {
		return "year" + t[len("year(4)"):]
	}
	return intDisplayWidth.ReplaceAllString(t, "$1")
}

// pipelineTablesIn: tên các bảng đang thuộc pipeline trong schema (cho nhận diện bảng tạm online DDL).
func (p *Pipeline) pipelineTablesIn(schema string) []string {
	p.tablesMu.RLock()
	defer p.tablesMu.RUnlock()
	var out []string
	for id := range p.tables {
		if id.Schema == schema {
			out = append(out, id.Table)
		}
	}
	return out
}
