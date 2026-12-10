package runner

import (
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

// The fixtures in testdata/spaced_names.* are real output of mysqldump 8.4 and pg_dump/pg_restore 17 for
// a database with the tables `order` and `order items` (plus `odd``name` and the view `order view` in
// MySQL, and GRANTs, COMMENTs, a trigger, a policy and row security in PostgreSQL).

func readFixture(t *testing.T, name string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", name))
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// A table name with a space must not be read as its first word: selecting `order` must not restore
// `order items`, and selecting `order items` must find it.
func TestMySQLPartialFilterSpacedAndEscapedNames(t *testing.T) {
	dump := readFixture(t, "spaced_names.mysqldump.sql")
	run := func(objects ...string) (string, error) {
		out, err := io.ReadAll(NewMySQLPartialFilterIn(strings.NewReader(dump), "shop", objects))
		return string(out), err
	}
	const (
		orderDDL   = "CREATE TABLE `order` ("
		orderRows  = "INSERT INTO `order` VALUES"
		orderTrg   = "TRIGGER `trg_o` BEFORE INSERT ON `order`"
		itemsDDL   = "CREATE TABLE `order items` ("
		itemsRows  = "INSERT INTO `order items` VALUES"
		itemsTrg   = "TRIGGER `trg x` BEFORE INSERT ON `order items`"
		oddDDL     = "CREATE TABLE `odd``name` ("
		oddRows    = "INSERT INTO `odd``name` VALUES"
		viewCreate = "VIEW `order view` AS"
	)
	all := []string{orderDDL, orderRows, orderTrg, itemsDDL, itemsRows, itemsTrg, oddDDL, oddRows, viewCreate}
	for _, s := range all {
		if !strings.Contains(dump, s) {
			t.Fatalf("fixture lacks %q", s)
		}
	}
	check := func(name string, objects []string, want ...string) {
		t.Helper()
		out, err := run(objects...)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		wantSet := map[string]bool{}
		for _, w := range want {
			wantSet[w] = true
		}
		for _, s := range all {
			if got := strings.Contains(out, s); got != wantSet[s] {
				t.Errorf("%s: contains %q = %v, want %v", name, s, got, wantSet[s])
			}
		}
	}
	check("order", []string{"order"}, orderDDL, orderRows, orderTrg)
	check("order items", []string{"order items"}, itemsDDL, itemsRows, itemsTrg)
	check("shop.order items", []string{"shop.order items"}, itemsDDL, itemsRows, itemsTrg)
	check("odd`name", []string{"odd`name"}, oddDDL, oddRows)
	check("order view", []string{"order view"}, viewCreate)

	if _, err := run("order it"); err == nil || !strings.Contains(err.Error(), "not found") {
		t.Fatalf("a prefix of a spaced name must not match: %v", err)
	}
}

func pgFixtureFilter(t *testing.T, objects ...string) (ids []string, warnings []string) {
	t.Helper()
	info, err := parsePGSchemaMetadata([]byte(readFixture(t, "spaced_names.pg_schema.sql")))
	if err != nil {
		t.Fatal(err)
	}
	out, warnings, err := FilterPGTOC([]byte(readFixture(t, "spaced_names.pg_restore_l.txt")), objects, info)
	if err != nil {
		t.Fatalf("%v: %v", objects, err)
	}
	for _, line := range strings.Split(string(out), "\n") {
		if id, _, ok := strings.Cut(line, ";"); ok && id != "" {
			ids = append(ids, id)
		}
	}
	sort.Strings(ids)
	return ids, warnings
}

func sortedIDs(ids ...string) string {
	sort.Strings(ids)
	return strings.Join(ids, " ")
}

// pg_restore -l prints names unquoted, so "order items" must not be read as "order"; and the GRANTs and
// COMMENTs of a selected table must be restored with it.
func TestPGTOCFilterSpacedNamesKeepsACLAndComments(t *testing.T) {
	// 218 TABLE order, 3448 COMMENT, 3449 ACL, 217 SEQUENCE order_id_seq, 3456 OWNED BY, 3458 SEQUENCE SET,
	// 3280 DEFAULT, 3438 TABLE DATA, 3283 CONSTRAINT order_pkey, 3284 INDEX order_v_idx.
	orderIDs := []string{"218", "3448", "3449", "217", "3456", "3458", "3280", "3438", "3283", "3284"}
	// 220 TABLE order items, 3450/3451 COMMENT table/column, 3452/3453 ACL table/column, 219 SEQUENCE,
	// 3454 OWNED BY, 3455 sequence ACL, 3457 SEQUENCE SET, 3281 DEFAULT, 3440 TABLE DATA, 3286 CONSTRAINT,
	// 3459 constraint COMMENT, 3287 INDEX, 3289 TRIGGER, 3435 ROW SECURITY, 3436 POLICY.
	itemsIDs := []string{"220", "3450", "3451", "3452", "3453", "219", "3454", "3455", "3457", "3281", "3440",
		"3286", "3459", "3287", "3289", "3435", "3436"}
	const fk = "3288" // FK CONSTRAINT order items -> order

	ids, warnings := pgFixtureFilter(t, "order")
	if got, want := strings.Join(ids, " "), sortedIDs(orderIDs...); got != want {
		t.Errorf("order: kept %s, want %s", got, want)
	}
	if len(warnings) != 0 {
		t.Errorf("order: warnings %v", warnings)
	}

	for _, sel := range []string{"order items", "public.order items", `public."order items"`, `"order items"`} {
		ids, warnings = pgFixtureFilter(t, sel)
		if got, want := strings.Join(ids, " "), sortedIDs(itemsIDs...); got != want {
			t.Errorf("%s: kept %s, want %s", sel, got, want)
		}
		if len(warnings) != 1 || !strings.Contains(warnings[0], "order items_order_id_fkey") || !strings.Contains(warnings[0], "public.order is not selected") {
			t.Errorf("%s: warnings %v", sel, warnings)
		}
	}

	ids, warnings = pgFixtureFilter(t, "order", "order items")
	if got, want := strings.Join(ids, " "), sortedIDs(append(append([]string{fk}, orderIDs...), itemsIDs...)...); got != want {
		t.Errorf("both: kept %s, want %s", got, want)
	}
	if len(warnings) != 0 {
		t.Errorf("both: warnings %v", warnings)
	}

	info, _ := parsePGSchemaMetadata([]byte(readFixture(t, "spaced_names.pg_schema.sql")))
	if _, _, err := FilterPGTOC([]byte(readFixture(t, "spaced_names.pg_restore_l.txt")), []string{"order it"}, info); err == nil || !strings.Contains(err.Error(), "not found") {
		t.Fatalf("a prefix of a spaced name must not match: %v", err)
	}
}

// The DDL parser must read quoted identifiers with spaces whole.
func TestParsePGSchemaMetadataSpacedNames(t *testing.T) {
	info, err := parsePGSchemaMetadata([]byte(readFixture(t, "spaced_names.pg_schema.sql")))
	if err != nil {
		t.Fatal(err)
	}
	for k, want := range map[string]string{
		"public.order items_id_seq": "public.order items",
		"public.order_id_seq":       "public.order",
	} {
		if got := info.SequenceOwners[k]; got != want {
			t.Errorf("SequenceOwners[%q] = %q, want %q", k, got, want)
		}
	}
	for k, want := range map[string]string{
		"public.order items_v_idx": "public.order items",
		"public.order_v_idx":       "public.order",
	} {
		if got := info.IndexTables[k]; got != want {
			t.Errorf("IndexTables[%q] = %q, want %q", k, got, want)
		}
	}
	if got := info.FKReferences["public.order items.order items_order_id_fkey"]; got != "public.order" {
		t.Errorf("FK reference = %q, want public.order (all: %v)", got, info.FKReferences)
	}
}

// A table with a space in its name can be selected; separators and control characters still cannot.
func TestValidateRestoreObjectsSpacedNames(t *testing.T) {
	if err := ValidateRestoreObjects([]string{"order items", "public.order items", "orders"}); err != nil {
		t.Fatalf("spaced names refused: %v", err)
	}
	for _, bad := range []string{"bad;name--", "a  b", "a\tb", "a\nb", `a"b`, "a`b"} {
		if err := ValidateRestoreObjects([]string{bad}); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
}
