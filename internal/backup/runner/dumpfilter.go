package runner

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"regexp"
	"sort"
	"strings"
)

// gtidPurgedFilter comments out the `SET @@GLOBAL.GTID_PURGED=...;` statement of a mysqldump stream so the
// dump can be loaded into a server that already has GTIDs (a new database next to the source, or any
// non-empty server). The recorded GTID set stays in the catalog for point-in-time recovery.
//
// It also comments out mysqldump's `SET @@SESSION.SQL_LOG_BIN= 0;` and the statement that restores it:
// a restore creates its database and replays binlogs with binary logging on, so the dump load must be
// logged too, or replicas of the restore target get the database and the replay but not the data (they
// break or silently diverge). Setting SQL_LOG_BIN also needs SYSTEM_VARIABLES_ADMIN or
// SESSION_VARIABLES_ADMIN, which a restore user should not need.
type gtidPurgedFilter struct {
	r      *bufio.Reader
	out    bytes.Buffer
	inStmt bool
	err    error
}

// NewGTIDPurgedFilter wraps a mysqldump stream.
func NewGTIDPurgedFilter(r io.Reader) io.Reader {
	return &gtidPurgedFilter{r: bufio.NewReaderSize(r, 1<<20)}
}

var gtidPurgedPrefix = []byte("SET @@GLOBAL.GTID_PURGED=")

// sqlLogBinPrefix matches `SET @@SESSION.SQL_LOG_BIN= 0;` and `SET @@SESSION.SQL_LOG_BIN = @MYSQLDUMP_TEMP_LOG_BIN;`
// (reading @@SESSION.SQL_LOG_BIN into @MYSQLDUMP_TEMP_LOG_BIN needs no privilege and is kept).
var sqlLogBinPrefix = []byte("SET @@SESSION.SQL_LOG_BIN")

func isFilteredDumpSet(trimmed []byte) bool {
	return bytes.HasPrefix(trimmed, gtidPurgedPrefix) ||
		(len(trimmed) > len(sqlLogBinPrefix) && bytes.EqualFold(trimmed[:len(sqlLogBinPrefix)], sqlLogBinPrefix) &&
			(trimmed[len(sqlLogBinPrefix)] == '=' || trimmed[len(sqlLogBinPrefix)] == ' '))
}

func (f *gtidPurgedFilter) Read(p []byte) (int, error) {
	for f.out.Len() == 0 && f.err == nil {
		line, err := f.r.ReadSlice('\n')
		if err == bufio.ErrBufferFull {
			// Very long line (bulk INSERT): pass through unchanged.
			f.out.Write(line)
			continue
		}
		if len(line) > 0 {
			trimmed := bytes.TrimLeft(line, " \t")
			switch {
			case f.inStmt:
				f.out.WriteString("-- ")
				f.out.Write(line)
				if bytes.Contains(line, []byte(";")) {
					f.inStmt = false
				}
			case isFilteredDumpSet(trimmed):
				f.out.WriteString("-- [strand] ")
				f.out.Write(line)
				f.inStmt = !bytes.Contains(line, []byte(";"))
			default:
				f.out.Write(line)
			}
		}
		if err != nil {
			f.err = err
		}
	}
	if f.out.Len() > 0 {
		return f.out.Read(p)
	}
	return 0, f.err
}

// StripGTIDPurged applies the filter to a whole dump.
func StripGTIDPurged(dump []byte) []byte {
	b, _ := io.ReadAll(NewGTIDPurgedFilter(bytes.NewReader(dump)))
	return b
}

// --- MySQL Partial Restore Stream Filter ---

// myIdentRE matches one MySQL identifier as mysqldump writes it in its section comments and trigger
// statements: backtick-quoted (a doubled backtick escapes one), double-quoted (ANSI_QUOTES, "" escapes a quote),
// single-quoted, or bare. A quoted name may contain spaces, so it must not stop at whitespace: `order items`
// is one table, not `order`.
const myIdentRE = "(?:`((?:[^`]|``)*)`" + `|"((?:[^"]|"")*)"|'((?:[^']|'')*)'|([^\s` + "`" + `"']+))`

var (
	myTableStructureRE = regexp.MustCompile(`^-- Table structure for table ` + myIdentRE + `\s*$`)
	myTableDataRE      = regexp.MustCompile(`^-- Dumping data for table ` + myIdentRE + `\s*$`)
	myViewStructureRE  = regexp.MustCompile(`^-- (?:Temporary|Final) view structure for view ` + myIdentRE + `\s*$`)
	mySectionHeaderRE  = regexp.MustCompile(`^-- (?:Table structure|Dumping data|Temporary view|Final view|Dumping events|Dumping routines|Dumping triggers|Current Database|Position to start)`)
	myTriggerOnTableRE = regexp.MustCompile(`(?is)\bTRIGGER\s+` + myIdentRE + `\s+.*?\bON\s+` + myIdentRE)
)

// myIdent returns the unescaped identifier captured by the myIdentRE that starts at group i of m.
func myIdent(m []string, i int) string {
	switch {
	case m[i+3] != "":
		return m[i+3]
	case m[i] != "":
		return strings.ReplaceAll(m[i], "``", "`")
	case m[i+1] != "":
		return strings.ReplaceAll(m[i+1], `""`, `"`)
	default:
		return strings.ReplaceAll(m[i+2], "''", "'")
	}
}

var myCurrentDatabaseRE = regexp.MustCompile("^-- Current Database: `((?:[^`]|``)*)`")

type mysqlPartialFilter struct {
	r              *bufio.Reader
	out            bytes.Buffer
	selected       map[string]bool // "db.table" (qualified) or "table" (any database)
	seenTables     map[string]bool // "db.table" of every table and view in the dump
	seenIn         map[string]map[string]bool
	currentDB      string
	inDropSec      bool
	inTriggerBlock bool
	trigBuf        bytes.Buffer
	err            error
	eofChecked     bool
}

// NewMySQLPartialFilter filters a mysqldump stream to only include the DDL/DML and triggers
// of the selected tables, preserving header SET statements and footer. An object is "table" or
// "database.table"; a bare name must not be ambiguous in a multi-database dump.
func NewMySQLPartialFilter(r io.Reader, objects []string) *mysqlPartialFilter {
	return NewMySQLPartialFilterIn(r, "", objects)
}

// NewMySQLPartialFilterIn is NewMySQLPartialFilter for a dump whose tables belong to database db until a
// "-- Current Database" header says otherwise (a single-database mysqldump has no such header).
func NewMySQLPartialFilterIn(r io.Reader, db string, objects []string) *mysqlPartialFilter {
	sel := make(map[string]bool, len(objects))
	for _, o := range objects {
		o = strings.TrimSpace(o)
		if o != "" {
			sel[o] = true
		}
	}
	return &mysqlPartialFilter{
		r:          bufio.NewReaderSize(r, 1<<20),
		selected:   sel,
		seenTables: make(map[string]bool),
		seenIn:     make(map[string]map[string]bool),
		currentDB:  db,
	}
}

func (f *mysqlPartialFilter) Err() error {
	if errors.Is(f.err, io.EOF) {
		return nil
	}
	return f.err
}

// see records a table or view of the current database and reports whether it is selected.
func (f *mysqlPartialFilter) see(tbl string) bool {
	f.seenTables[f.currentDB+"."+tbl] = true
	if f.seenIn[tbl] == nil {
		f.seenIn[tbl] = map[string]bool{}
	}
	f.seenIn[tbl][f.currentDB] = true
	return f.isSelected(tbl)
}

func (f *mysqlPartialFilter) isSelected(tbl string) bool {
	return f.selected[tbl] || (f.currentDB != "" && f.selected[f.currentDB+"."+tbl])
}

func (f *mysqlPartialFilter) checkMissing() error {
	if f.eofChecked {
		return f.err
	}
	f.eofChecked = true
	var names []string
	for t := range f.selected {
		names = append(names, t)
	}
	sort.Strings(names)
	for _, t := range names {
		if f.seenTables[t] {
			continue
		}
		dbs := f.seenIn[t]
		if len(dbs) == 0 {
			return fmt.Errorf("table %q not found in backup", t)
		}
		if len(dbs) > 1 {
			var in []string
			for db := range dbs {
				in = append(in, db)
			}
			sort.Strings(in)
			return fmt.Errorf("table %q exists in several databases of the backup (%s); select it as database.table", t, strings.Join(in, ", "))
		}
	}
	return nil
}

func (f *mysqlPartialFilter) Read(p []byte) (int, error) {
	for f.out.Len() == 0 && f.err == nil {
		line, err := f.r.ReadSlice('\n')
		if err == bufio.ErrBufferFull {
			if f.inTriggerBlock {
				f.trigBuf.Write(line)
			} else if !f.inDropSec {
				f.out.Write(line)
			}
			continue
		}
		if len(line) > 0 {
			lineStr := string(line)
			trimmed := strings.TrimSpace(lineStr)

			// Section start detection
			if m := myTableStructureRE.FindStringSubmatch(trimmed); m != nil {
				f.flushTrigger()
				f.inDropSec = !f.see(myIdent(m, 1))
				if !f.inDropSec {
					f.out.Write(line)
				}
			} else if m := myTableDataRE.FindStringSubmatch(trimmed); m != nil {
				f.flushTrigger()
				f.inDropSec = !f.isSelected(myIdent(m, 1))
				if !f.inDropSec {
					f.out.Write(line)
				}
			} else if m := myViewStructureRE.FindStringSubmatch(trimmed); m != nil {
				f.flushTrigger()
				f.inDropSec = !f.see(myIdent(m, 1))
				if !f.inDropSec {
					f.out.Write(line)
				}
			} else if strings.HasPrefix(trimmed, "-- ") && mySectionHeaderRE.MatchString(trimmed) {
				f.flushTrigger()
				if m := myCurrentDatabaseRE.FindStringSubmatch(trimmed); len(m) > 1 {
					f.currentDB = strings.ReplaceAll(m[1], "``", "`")
				}
				f.inDropSec = false
				f.out.Write(line)
			} else if !f.inDropSec {
				if strings.HasPrefix(trimmed, "DELIMITER ;;") {
					f.flushTrigger()
					f.inTriggerBlock = true
					f.trigBuf.Write(line)
				} else if f.inTriggerBlock {
					f.trigBuf.Write(line)
					if strings.HasPrefix(trimmed, "DELIMITER ;") {
						f.flushTrigger()
					}
				} else {
					f.out.Write(line)
				}
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				f.flushTrigger()
				if cerr := f.checkMissing(); cerr != nil {
					f.err = cerr
					return 0, f.err
				}
			}
			f.err = err
		}
	}
	if f.out.Len() > 0 {
		return f.out.Read(p)
	}
	return 0, f.err
}

func (f *mysqlPartialFilter) flushTrigger() {
	if f.trigBuf.Len() == 0 {
		f.inTriggerBlock = false
		return
	}
	bufStr := f.trigBuf.String()
	f.trigBuf.Reset()
	f.inTriggerBlock = false

	m := myTriggerOnTableRE.FindStringSubmatch(bufStr)
	if m != nil {
		if f.isSelected(myIdent(m, 5)) {
			f.out.WriteString(bufStr)
		}
	} else {
		// Non-trigger delimiter block or delimiter statement: output as is
		f.out.WriteString(bufStr)
	}
}

// --- PostgreSQL TOC Filter ---

// PGTOCInfo holds foreign key, sequence ownership, and index mappings extracted from a pg_dump archive.
type PGTOCInfo struct {
	FKReferences   map[string]string // schema.table.constraint -> schema.reftable
	SequenceOwners map[string]string // schema.seq -> schema.table
	IndexTables    map[string]string // schema.index -> schema.table
}

// unquotePGIdent removes wrapping quotes and unescapes double quotes ("" -> ").
func unquotePGIdent(s string) string {
	s = strings.TrimSpace(s)
	if len(s) >= 2 && s[0] == '"' && s[len(s)-1] == '"' {
		return strings.ReplaceAll(s[1:len(s)-1], `""`, `"`)
	}
	return s
}

// splitPGQualifiedIdent splits a qualified PostgreSQL identifier into its unquoted components. Whitespace
// is part of a name (a selected object may be written unquoted, e.g. `public.order items`).
// e.g. `"my schema"."Customers"` -> ["my schema", "Customers"]
// e.g. `public.orders` -> ["public", "orders"]
func splitPGQualifiedIdent(s string) []string {
	s = strings.TrimSpace(s)
	if s == "" {
		return nil
	}
	var parts []string
	var current strings.Builder
	inQuotes := false

	for i := 0; i < len(s); i++ {
		ch := s[i]
		if inQuotes {
			if ch == '"' {
				if i+1 < len(s) && s[i+1] == '"' {
					current.WriteByte('"')
					i++
				} else {
					inQuotes = false
				}
			} else {
				current.WriteByte(ch)
			}
		} else {
			if ch == '"' {
				inQuotes = true
			} else if ch == '.' {
				parts = append(parts, current.String())
				current.Reset()
			} else if ch == '(' || ch == ')' || ch == ',' || ch == ';' {
				break
			} else {
				current.WriteByte(ch)
			}
		}
	}
	if current.Len() > 0 || len(parts) > 0 {
		parts = append(parts, current.String())
	}
	return parts
}

type pgCommentHeader struct {
	Name   string
	Type   string
	Schema string
	Owner  string
}

func parsePGCommentHeader(line string) (pgCommentHeader, bool) {
	line = strings.TrimSpace(line)
	if !strings.HasPrefix(line, "-- Name:") {
		return pgCommentHeader{}, false
	}
	content := strings.TrimPrefix(line, "-- Name:")
	parts := strings.Split(content, ";")
	var h pgCommentHeader
	for i, p := range parts {
		p = strings.TrimSpace(p)
		if i == 0 {
			h.Name = unquotePGIdent(p)
			continue
		}
		idx := strings.Index(p, ":")
		if idx == -1 {
			continue
		}
		key := strings.TrimSpace(p[:idx])
		val := strings.TrimSpace(p[idx+1:])
		switch strings.ToUpper(key) {
		case "TYPE":
			h.Type = strings.ToUpper(val)
		case "SCHEMA":
			h.Schema = unquotePGIdent(val)
		case "OWNER":
			h.Owner = unquotePGIdent(val)
		}
	}
	if h.Schema == "" || h.Schema == "-" {
		h.Schema = "public"
	}
	return h, true
}

// pgQualIdentRE matches a possibly qualified PostgreSQL identifier as pg_dump writes it in DDL: each part is
// either double-quoted (and may then contain spaces, dots and "" escapes) or bare.
const pgQualIdentRE = `(?:"(?:[^"]|"")*"|[^\s"(),;.]+)(?:\.(?:"(?:[^"]|"")*"|[^\s"(),;.]+))*`

var (
	pgIndexOnRE       = regexp.MustCompile(`(?i)\bON\s+(?:ONLY\s+)?(` + pgQualIdentRE + `)`)
	pgSeqOwnedByRE    = regexp.MustCompile(`(?i)\bOWNED\s+BY\s+(` + pgQualIdentRE + `)`)
	pgAlterTableRE    = regexp.MustCompile(`(?i)ALTER\s+TABLE\s+(?:ONLY\s+)?(` + pgQualIdentRE + `)`)
	pgNextvalRE       = regexp.MustCompile(`(?i)nextval\('((?:[^']|'')+)'::regclass\)`)
	pgAddConstraintRE = regexp.MustCompile(`(?i)ADD\s+CONSTRAINT\s+(` + pgQualIdentRE + `)`)
	pgReferencesRE    = regexp.MustCompile(`(?i)REFERENCES\s+(` + pgQualIdentRE + `)`)
)

// parsePGSchemaMetadata parses the DDL schema stream of pg_restore -s -f - into PGTOCInfo.
func parsePGSchemaMetadata(schemaDDL []byte) (PGTOCInfo, error) {
	info := PGTOCInfo{
		FKReferences:   make(map[string]string),
		SequenceOwners: make(map[string]string),
		IndexTables:    make(map[string]string),
	}

	scanner := bufio.NewScanner(bytes.NewReader(schemaDDL))
	var currentHeader *pgCommentHeader
	var stmtLines []string

	processBlock := func(h pgCommentHeader, block string) {
		switch h.Type {
		case "INDEX":
			if m := pgIndexOnRE.FindStringSubmatch(block); len(m) > 1 {
				tblParts := splitPGQualifiedIdent(m[1])
				tableSchema, tableName := h.Schema, ""
				if len(tblParts) >= 2 {
					tableSchema = tblParts[0]
					tableName = tblParts[1]
				} else if len(tblParts) == 1 {
					tableName = tblParts[0]
				}
				if tableSchema == "" || tableSchema == "-" {
					tableSchema = "public"
				}
				if tableName != "" {
					info.IndexTables[h.Schema+"."+h.Name] = tableSchema + "." + tableName
					info.IndexTables[h.Name] = tableSchema + "." + tableName
				}
			}
		case "SEQUENCE", "SEQUENCE OWNED BY":
			if m := pgSeqOwnedByRE.FindStringSubmatch(block); len(m) > 1 {
				target := m[1]
				if !strings.EqualFold(target, "NONE") {
					parts := splitPGQualifiedIdent(target)
					tableSchema, tableName := h.Schema, ""
					if len(parts) >= 3 {
						tableSchema = parts[len(parts)-3]
						tableName = parts[len(parts)-2]
					} else if len(parts) == 2 {
						tableName = parts[0]
					}
					if tableSchema == "" || tableSchema == "-" {
						tableSchema = "public"
					}
					if tableName != "" {
						info.SequenceOwners[h.Schema+"."+h.Name] = tableSchema + "." + tableName
						info.SequenceOwners[h.Name] = tableSchema + "." + tableName
					}
				}
			}
		case "DEFAULT":
			mAlt := pgAlterTableRE.FindStringSubmatch(block)
			mNext := pgNextvalRE.FindStringSubmatch(block)
			if len(mAlt) > 1 && len(mNext) > 1 {
				tblParts := splitPGQualifiedIdent(mAlt[1])
				tableSchema, tableName := h.Schema, ""
				if len(tblParts) >= 2 {
					tableSchema = tblParts[0]
					tableName = tblParts[1]
				} else if len(tblParts) == 1 {
					tableName = tblParts[0]
				}
				if tableSchema == "" || tableSchema == "-" {
					tableSchema = "public"
				}

				seqParts := splitPGQualifiedIdent(strings.ReplaceAll(mNext[1], "''", "'"))
				seqSchema, seqName := h.Schema, ""
				if len(seqParts) >= 2 {
					seqSchema = seqParts[0]
					seqName = seqParts[1]
				} else if len(seqParts) == 1 {
					seqName = seqParts[0]
				}
				if seqSchema == "" || seqSchema == "-" {
					seqSchema = "public"
				}
				if seqName != "" && tableName != "" {
					key := seqSchema + "." + seqName
					if info.SequenceOwners[key] == "" {
						info.SequenceOwners[key] = tableSchema + "." + tableName
						info.SequenceOwners[seqName] = tableSchema + "." + tableName
					}
				}
			}
		case "FK CONSTRAINT":
			mAlt := pgAlterTableRE.FindStringSubmatch(block)
			mConst := pgAddConstraintRE.FindStringSubmatch(block)
			mRef := pgReferencesRE.FindStringSubmatch(block)
			if len(mAlt) > 1 && len(mRef) > 1 {
				srcParts := splitPGQualifiedIdent(mAlt[1])
				srcSchema, srcTable := h.Schema, ""
				if len(srcParts) >= 2 {
					srcSchema = srcParts[0]
					srcTable = srcParts[1]
				} else if len(srcParts) == 1 {
					srcTable = srcParts[0]
				}
				if srcSchema == "" || srcSchema == "-" {
					srcSchema = "public"
				}

				refParts := splitPGQualifiedIdent(mRef[1])
				refSchema, refTable := h.Schema, ""
				if len(refParts) >= 2 {
					refSchema = refParts[0]
					refTable = refParts[1]
				} else if len(refParts) == 1 {
					refTable = refParts[0]
				}
				if refSchema == "" || refSchema == "-" {
					refSchema = "public"
				}

				constName := ""
				if len(mConst) > 1 {
					constName = unquotePGIdent(mConst[1])
				} else {
					// Fallback to name in header
					fields := strings.Fields(h.Name)
					if len(fields) > 1 {
						constName = fields[len(fields)-1]
					} else {
						constName = h.Name
					}
				}

				if srcTable != "" && constName != "" && refTable != "" {
					fkKey := srcSchema + "." + srcTable + "." + constName
					refKey := refSchema + "." + refTable
					info.FKReferences[fkKey] = refKey
					info.FKReferences[srcTable+"."+constName] = refKey
					info.FKReferences[constName] = refKey
				}
			}
		}
	}

	for scanner.Scan() {
		line := scanner.Text()
		if h, ok := parsePGCommentHeader(line); ok {
			if currentHeader != nil {
				processBlock(*currentHeader, strings.Join(stmtLines, "\n"))
			}
			hh := h
			currentHeader = &hh
			stmtLines = nil
		} else if currentHeader != nil {
			stmtLines = append(stmtLines, line)
		}
	}
	if currentHeader != nil {
		processBlock(*currentHeader, strings.Join(stmtLines, "\n"))
	}
	return info, scanner.Err()
}

// pgTOCEntry is one entry line of `pg_restore -l`: "dumpId; tableoid oid DESC namespace tag owner". The
// namespace, tag and owner are printed unquoted, so a name with spaces ("order items") cannot be split off
// by whitespace: the entry keeps "namespace tag" whole and FilterPGTOC matches it against known names.
type pgTOCEntry struct {
	desc  string // "TABLE", "TABLE DATA", "FK CONSTRAINT", ...
	body  string // "namespace tag"
	owner string
}

// pgTOCDescs are the multi-word entry types of pg_dump, longest first, so "TABLE DATA" is not read as
// "TABLE" and "DEFAULT ACL" not as "DEFAULT".
var pgTOCDescs = []string{
	"MATERIALIZED VIEW DATA", "SEQUENCE OWNED BY", "PUBLICATION TABLES IN SCHEMA", "PUBLICATION TABLE",
	"MATERIALIZED VIEW", "FK CONSTRAINT", "CHECK CONSTRAINT", "EVENT TRIGGER", "FOREIGN TABLE", "TABLE ATTACH",
	"INDEX ATTACH", "LARGE OBJECT", "SEQUENCE SET", "TABLE DATA", "ROW SECURITY", "DEFAULT ACL",
}

func parsePGTOCLine(line string) (pgTOCEntry, bool) {
	s := strings.TrimRight(strings.TrimLeft(line, " \t"), "\r\n")
	if s == "" || s[0] == ';' {
		return pgTOCEntry{}, false
	}
	_, s, ok := strings.Cut(s, ";")
	if !ok {
		return pgTOCEntry{}, false
	}
	s = strings.TrimLeft(s, " ")
	// tableoid and oid
	for i := 0; i < 2; i++ {
		if _, s, ok = strings.Cut(s, " "); !ok {
			return pgTOCEntry{}, false
		}
	}
	var e pgTOCEntry
	for _, d := range pgTOCDescs {
		if strings.HasPrefix(s, d+" ") {
			e.desc, s = d, s[len(d)+1:]
			break
		}
	}
	if e.desc == "" {
		if e.desc, s, ok = strings.Cut(s, " "); !ok {
			return pgTOCEntry{}, false
		}
	}
	// The owner is the last field (empty for some entries, which then end in a space).
	if i := strings.LastIndexByte(s, ' '); i >= 0 {
		e.body, e.owner = s[:i], s[i+1:]
	} else {
		e.body = s
	}
	return e, true
}

// pgCutIdent splits a leading identifier as pg_dump's fmtId writes it (double-quoted or bare) off s.
func pgCutIdent(s string) (ident, rest string) {
	if strings.HasPrefix(s, `"`) {
		for i := 1; i < len(s); i++ {
			if s[i] == '"' {
				if i+1 < len(s) && s[i+1] == '"' {
					i++
					continue
				}
				return unquotePGIdent(s[:i+1]), s[i+1:]
			}
		}
		return unquotePGIdent(s), ""
	}
	if i := strings.IndexByte(s, ' '); i >= 0 {
		return s[:i], s[i:]
	}
	return s, ""
}

// FilterPGTOC filters the raw output of `pg_restore -l` to keep only the selected tables and their
// dependent objects (TABLE DATA, SEQUENCE, SEQUENCE OWNED BY, SEQUENCE SET, DEFAULT, CONSTRAINT,
// INDEX, TRIGGER, COMMENT, ACL, POLICY, ROW SECURITY, and needed SCHEMAs). FK constraints to unselected
// tables are dropped and returned as warnings. If any selected table is not found, an error is returned.
//
// Names in the listing are unquoted and may contain spaces, so names are never split on whitespace:
// a schema is matched against the schemas of the listing, and a table against the tables of the
// listing (the longest one that fits wins, so "order items_pkey" of table "order items" never belongs
// to table "order").
func FilterPGTOC(toc []byte, selectedObjects []string, info PGTOCInfo) ([]byte, []string, error) {
	if info.FKReferences == nil {
		info.FKReferences = make(map[string]string)
	}
	if info.SequenceOwners == nil {
		info.SequenceOwners = make(map[string]string)
	}
	if info.IndexTables == nil {
		info.IndexTables = make(map[string]string)
	}

	normSchema := func(schema string) string {
		if schema == "" || schema == "-" {
			return "public"
		}
		return schema
	}

	normalizeObj := func(obj string) (schema, table string) {
		obj = strings.TrimSpace(obj)
		if obj == "" {
			return "", ""
		}
		parts := splitPGQualifiedIdent(obj)
		switch len(parts) {
		case 0:
			return "", ""
		case 1:
			return "public", parts[0]
		default:
			return normSchema(parts[0]), parts[1]
		}
	}

	selectedSet := make(map[string]bool, len(selectedObjects))
	knownSchemas := map[string]bool{"public": true, "-": true}
	for _, obj := range selectedObjects {
		if schema, table := normalizeObj(obj); table != "" {
			selectedSet[schema+"."+table] = true
			knownSchemas[schema] = true
		}
	}
	isTableSelected := func(schema, table string) bool {
		return selectedSet[normSchema(schema)+"."+table]
	}
	selectedOwner := func(owner string) bool {
		if owner == "" {
			return false
		}
		if !strings.Contains(owner, ".") {
			owner = "public." + owner
		}
		return selectedSet[owner]
	}

	var lines []string
	var entries []*pgTOCEntry
	scanner := bufio.NewScanner(bytes.NewReader(toc))
	scanner.Buffer(make([]byte, 0, 64*1024), 16<<20)
	for scanner.Scan() {
		line := scanner.Text()
		lines = append(lines, line)
		if e, ok := parsePGTOCLine(line); ok {
			entries = append(entries, &e)
			if e.desc == "SCHEMA" {
				if _, name, ok := strings.Cut(e.body, " "); ok {
					knownSchemas[name] = true
				}
			}
		} else {
			entries = append(entries, nil)
		}
	}
	if err := scanner.Err(); err != nil {
		return nil, nil, err
	}

	// splitSchema splits "namespace rest" at the longest known schema.
	splitSchema := func(body string) (schema, rest string) {
		best := -1
		for s := range knownSchemas {
			if len(s) > best && strings.HasPrefix(body, s+" ") {
				best, schema, rest = len(s), s, body[len(s)+1:]
			}
		}
		if best < 0 {
			schema, rest, _ = strings.Cut(body, " ")
		}
		return normSchema(schema), rest
	}

	// First pass: find which tables exist and which schemas are needed.
	seenTables := make(map[string]map[string]bool) // schema -> tables
	neededSchemas := make(map[string]bool)
	for _, e := range entries {
		if e == nil || (e.desc != "TABLE" && e.desc != "VIEW") {
			continue
		}
		schema, table := splitSchema(e.body)
		if seenTables[schema] == nil {
			seenTables[schema] = map[string]bool{}
		}
		seenTables[schema][table] = true
		if isTableSelected(schema, table) {
			neededSchemas[schema] = true
		}
	}

	// Verify all selected objects exist.
	for _, obj := range selectedObjects {
		schema, table := normalizeObj(obj)
		if table == "" {
			continue
		}
		if !seenTables[schema][table] {
			return nil, nil, fmt.Errorf("table %q not found in backup", obj)
		}
	}

	// splitTable splits "table name" (a CONSTRAINT, DEFAULT, TRIGGER, POLICY or FK CONSTRAINT tag) at the
	// longest table of the schema it starts with.
	splitTable := func(schema, rest string) (table, name string) {
		best := -1
		for t := range seenTables[schema] {
			if len(t) > best && strings.HasPrefix(rest, t+" ") {
				best, table, name = len(t), t, rest[len(t)+1:]
			}
		}
		if best < 0 {
			table, name, _ = strings.Cut(rest, " ")
		}
		return table, name
	}

	seqOwner := func(schema, seqName string) string {
		if o := info.SequenceOwners[schema+"."+seqName]; o != "" {
			return o
		}
		return info.SequenceOwners[seqName]
	}
	indexTable := func(schema, indexName string) string {
		if t := info.IndexTables[schema+"."+indexName]; t != "" {
			return t
		}
		return info.IndexTables[indexName]
	}

	// keepObjectRef reports whether a COMMENT or ACL tag ("TABLE name", "COLUMN tbl.col",
	// "CONSTRAINT c ON tbl", ...) of an object in schema belongs to a selected table. pg_dump writes
	// these tags with quoted identifiers.
	keepObjectRef := func(schema, tag string) bool {
		for _, kind := range []string{"MATERIALIZED VIEW ", "FOREIGN TABLE ", "TABLE ", "VIEW "} {
			if strings.HasPrefix(tag, kind) {
				return isTableSelected(schema, unquotePGIdent(tag[len(kind):]))
			}
		}
		switch {
		case strings.HasPrefix(tag, "COLUMN "):
			table, _ := pgCutIdent(tag[len("COLUMN "):])
			return isTableSelected(schema, table)
		case strings.HasPrefix(tag, "SEQUENCE "):
			return selectedOwner(seqOwner(schema, unquotePGIdent(tag[len("SEQUENCE "):])))
		case strings.HasPrefix(tag, "INDEX "):
			return selectedOwner(indexTable(schema, unquotePGIdent(tag[len("INDEX "):])))
		}
		for _, kind := range []string{"CONSTRAINT ", "TRIGGER ", "POLICY ", "RULE "} {
			if strings.HasPrefix(tag, kind) {
				_, rest := pgCutIdent(tag[len(kind):])
				if strings.HasPrefix(rest, " ON ") {
					return isTableSelected(schema, unquotePGIdent(rest[len(" ON "):]))
				}
				return false
			}
		}
		return false
	}

	// Second pass: filter items.
	var out bytes.Buffer
	var warnings []string
	for i, line := range lines {
		e := entries[i]
		if e == nil {
			out.WriteString(line + "\n")
			continue
		}
		keep := false
		switch e.desc {
		case "SCHEMA":
			// "- schemaName"
			_, name, _ := strings.Cut(e.body, " ")
			keep = neededSchemas[name]

		case "TABLE", "VIEW", "TABLE DATA", "ROW SECURITY":
			schema, table := splitSchema(e.body)
			keep = isTableSelected(schema, table)

		case "DEFAULT", "CONSTRAINT", "TRIGGER", "POLICY":
			// "schema table name"
			schema, rest := splitSchema(e.body)
			table, _ := splitTable(schema, rest)
			keep = isTableSelected(schema, table)

		case "SEQUENCE", "SEQUENCE OWNED BY", "SEQUENCE SET":
			schema, seqName := splitSchema(e.body)
			if ownerTable := seqOwner(schema, seqName); ownerTable != "" {
				keep = selectedOwner(ownerTable)
			} else {
				warnings = append(warnings, fmt.Sprintf("sequence %s.%s dropped: owning table could not be resolved", schema, seqName))
			}

		case "FK CONSTRAINT":
			schema, rest := splitSchema(e.body)
			table, constraintName := splitTable(schema, rest)
			if isTableSelected(schema, table) {
				refTable := info.FKReferences[schema+"."+table+"."+constraintName]
				if refTable == "" {
					refTable = info.FKReferences[table+"."+constraintName]
				}
				if refTable == "" {
					refTable = info.FKReferences[constraintName]
				}
				switch {
				case refTable == "":
					warnings = append(warnings, fmt.Sprintf("foreign key constraint %s on %s.%s dropped: referenced table could not be resolved", constraintName, schema, table))
				case selectedOwner(refTable):
					keep = true
				default:
					if !strings.Contains(refTable, ".") {
						refTable = "public." + refTable
					}
					warnings = append(warnings, fmt.Sprintf("foreign key constraint %s on %s.%s dropped: referenced table %s is not selected", constraintName, schema, table, refTable))
				}
			}

		case "INDEX":
			schema, indexName := splitSchema(e.body)
			if table := indexTable(schema, indexName); table != "" {
				keep = selectedOwner(table)
			} else {
				// If index cannot be resolved, check if it's a primary key index on a selected table
				for sel := range selectedSet {
					tName := sel
					if idx := strings.Index(sel, "."); idx != -1 {
						tName = sel[idx+1:]
					}
					if indexName == tName+"_pkey" || indexName == sel+"_pkey" {
						return nil, nil, fmt.Errorf("cannot restore table %q: primary key index %q could not be resolved", sel, indexName)
					}
				}
				warnings = append(warnings, fmt.Sprintf("index %s.%s dropped: owning table could not be resolved", schema, indexName))
			}

		case "COMMENT", "ACL":
			// "schema KIND tag" ("-" as schema for objects outside a schema)
			schema, tag := splitSchema(e.body)
			keep = keepObjectRef(schema, tag)
		}
		if keep {
			out.WriteString(line + "\n")
		}
	}

	return out.Bytes(), warnings, nil
}
