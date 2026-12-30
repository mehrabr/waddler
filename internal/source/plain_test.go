package source

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/mehrabr/waddler/internal/engine"
	"github.com/mehrabr/waddler/internal/sqlutil"
)

// countPlain assumes that plain values never change the type DuckDB found in the
// start of a file. DuckDB does not document that. If this fails after a DuckDB
// upgrade, take the type it names out of plainValue.
func TestPlainTypesMatchDuckDB(t *testing.T) {
	eng, err := engine.New()
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	types := []string{"BIGINT", "DOUBLE", "DATE", "TIMESTAMP", "BOOLEAN", "VARCHAR", "VARCHAR"}
	const start = "1;1.5;2024-01-01;2024-01-01 10:00:00;true;x;\n"       // the last column starts empty
	const plainRow = "-20;-0.25;1999-12-31;1999-12-31 23:59:59;false;y;" // plain in every column at once
	accepted := make([]int, len(types))
	var found csvFormat
	for _, late := range []string{
		"", "0", "7", "-7", "-0", "+7", "007", "7 ", "1_000", "9223372036854775807", "-9223372036854775808", "9223372036854775808",
		"123456789012345", "1234567890123456", "0.5", "-0.0", "2.50", "00.5", ".5", "5.", "1e5", "0.12345678901234", "0.12345678901234567", "nan", "inf",
		"2024-02-29", "0001-01-01", "9999-12-31", "2024-02-30", "2024-1-2", "31/01/2024", "20240102", "infinity",
		"2024-02-29 23:59:59", "0001-01-01 00:00:00", "9999-12-31 23:59:59", "2024-01-02T03:04:05", "2024-01-02 03:04",
		"2024-01-02 03:04:05.5", "2024-01-02 03:04:05+02", "2024-01-02 24:00:00", "true", "false", "True", "t", "03:04:05", "x", "NULL",
		plainRow,
	} {
		row := late
		if late != plainRow {
			row = strings.Repeat(late+";", len(types)-1) + late
		}
		path := filepath.Join(t.TempDir(), "in.csv")
		content := "a;b;c;d;e;f;g\n" + strings.Repeat(start, 5000) + row + "\n"
		if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
		fixed := sqlutil.QuoteLiteral(path) + `, skip = 0, comment = '', quote = '"'`
		args := fixed + ", delim = ';', escape = ''"
		if late == "" { // the start is the same in every file; a short one keeps this test quick
			if found, err = sniffCSV(eng, args+", sample_size = 2048"); err != nil {
				t.Fatal(err)
			}
		}
		whole, err := sniffCSV(eng, args+wholeFile)
		if err != nil {
			t.Fatal(err)
		}
		_, plain := countPlain(eng, fixed, found)
		if len(plain) != len(types) || len(whole.columns) != len(types) {
			t.Fatalf("%q: %d columns checked, %d detected, want %d", late, len(plain), len(whole.columns), len(types))
		}
		for i, want := range types {
			if got := found.columns[i].Type; got != want {
				t.Fatalf("DuckDB finds %s in the start of the file, want %s", got, want)
			}
			if plain[i] {
				accepted[i]++
				if got := whole.columns[i].Type; got != want {
					t.Errorf("%q is plain for %s, but DuckDB finds %s in the whole file", late, want, got)
				}
			}
		}
		if late == plainRow && slices.Contains(plain, false) {
			t.Errorf("%q: plain columns %v, want all", late, plain)
		}
		if !slices.Contains(plain, false) && (whole.header != found.header || whole.dates != found.dates) {
			t.Errorf("%q is plain, but the whole file has header %s and formats %q, not %s and %q", late, whole.header, whole.dates, found.header, found.dates)
		}
	}
	for i, n := range accepted[:len(types)-1] { // only the empty value is plain in the last column
		if n < 2 {
			t.Errorf("only the empty value is plain for %s, so this test does not check it", types[i])
		}
	}
}
