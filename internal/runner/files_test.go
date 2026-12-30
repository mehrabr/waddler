package runner_test

import (
	"database/sql"
	"encoding/csv"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	_ "github.com/duckdb/duckdb-go/v2"

	"github.com/mehrabr/waddler/internal/config"
	"github.com/mehrabr/waddler/internal/runner"
)

// These tests run whole pipelines over files and read the output back without
// waddler: encoding/csv for CSV, and a separate DuckDB connection for Parquet
// and for telling a null from an empty string in CSV.

// table is a file's contents. A nil cell is a null.
type table struct {
	columns []string
	types   []string // DuckDB type names
	rows    [][]any
}

func TestRun_CSVToCSV(t *testing.T) {
	out := filepath.Join(t.TempDir(), "out.csv")
	runFile(t, "csv", testdataPath("files/contacts.csv"), "SELECT * FROM src ORDER BY id", "csv", out, 5)
	checkCSV(t, out, table{
		columns: []string{"id", "name", "note", "amount", "joined", "active"},
		rows: [][]any{
			{"1", "Khan, Amina", `said "hello", then left`, "1234.5", "2024-01-15", "true"},
			{"2", "Zoë Müller", "line one\nline two\n\nline four", "-0.25", "2023-12-31", "false"},
			{"3", "山田太郎", "🦆 naïve café", "0.0", "2024-02-29", "true"},
			{"4", nil, nil, nil, nil, nil},
			{"5", "O'Brien", "  padded  ", "99.99", "1999-07-04", "false"},
		},
	})
}

// The name of the output says how it is packed, not the name it is written under first.
func TestRun_PackedCSV(t *testing.T) {
	for name, magic := range map[string]string{"out.csv.gz": "\x1f\x8b", "out.csv.zst": "\x28\xb5\x2f\xfd"} {
		out := filepath.Join(t.TempDir(), name)
		runFile(t, "csv", testdataPath("files/contacts.csv"), "SELECT id FROM src ORDER BY id", "csv", out, 5)
		if got, err := os.ReadFile(out); err != nil || !strings.HasPrefix(string(got), magic) {
			t.Errorf("%s starts with %.4q, error %v, want %q", name, got, err, magic)
		}
		compare(t, name, queryTable(t, "SELECT id FROM read_csv("+quote(out)+")"), table{
			columns: []string{"id"}, types: []string{"BIGINT"},
			rows: [][]any{{int64(1)}, {int64(2)}, {int64(3)}, {int64(4)}, {int64(5)}},
		})
	}
}

func TestRun_CSVToParquet(t *testing.T) {
	out := filepath.Join(t.TempDir(), "out.parquet")
	runFile(t, "csv", testdataPath("files/contacts.csv"), "SELECT * FROM src ORDER BY id", "parquet", out, 5)
	checkParquet(t, out, contactsTable())
}

func TestRun_JSONToCSV(t *testing.T) {
	out := filepath.Join(t.TempDir(), "out.csv")
	runFile(t, "json", testdataPath("files/events.json"), "SELECT * FROM src ORDER BY id", "csv", out, 6)
	checkCSV(t, out, table{
		columns: []string{"id", "name", "note", "amount", "active"},
		rows: [][]any{
			{"1", "Khan, Amina", `said "hello", then left`, "1234.5", "true"},
			{"2", "Zoë Müller", "line one\nline two\n\nline four", "-0.25", "false"},
			{"3", "山田太郎", "🦆 naïve café", "0.0", "true"},
			{"4", nil, nil, nil, nil},
			{"5", "O'Brien", "", "99.99", "false"},
			{"6", "missing keys", nil, nil, nil},
		},
	})
}

func TestRun_ParquetToCSV(t *testing.T) {
	dir := t.TempDir()
	src := filepath.Join(dir, "in.parquet")
	out := filepath.Join(dir, "out.csv")
	writeParquet(t, src)
	runFile(t, "parquet", src, "SELECT * FROM src ORDER BY id", "csv", out, 4)
	checkCSV(t, out, table{
		columns: []string{"id", "name", "note", "price", "seen_at"},
		rows: [][]any{
			{"1", "Khan, Amina", `said "hello", then left`, "10.50", "2024-01-15 08:30:00.123456"},
			{"2", "山田太郎", "line one\nline two", "-0.01", "1969-12-31 23:59:59"},
			{"3", nil, nil, nil, nil},
			{"9223372036854775807", "O'Brien", "", "99999999.99", "2024-02-29 00:00:00"},
		},
	})
}

// visits.json has a repeated row and is not in id order. The transform sorts
// descending, so neither file order nor an ascending sort gives the right answer.
func TestRun_KeepsDuplicatesOrderAndEmptyStrings(t *testing.T) {
	const transform = "SELECT * FROM src ORDER BY id DESC"
	columns := []string{"id", "name", "note"}

	t.Run("parquet", func(t *testing.T) {
		out := filepath.Join(t.TempDir(), "out.parquet")
		runFile(t, "json", testdataPath("files/visits.json"), transform, "parquet", out, 4)
		checkParquet(t, out, table{
			columns: columns,
			types:   []string{"BIGINT", "VARCHAR", "VARCHAR"},
			rows: [][]any{
				{int64(3), "Khan, Amina", "came back"},
				{int64(3), "Khan, Amina", "came back"},
				{int64(2), "Zoë Müller", ""},
				{int64(1), "山田太郎", nil},
			},
		})
	})

	t.Run("csv", func(t *testing.T) {
		out := filepath.Join(t.TempDir(), "out.csv")
		runFile(t, "json", testdataPath("files/visits.json"), transform, "csv", out, 4)
		checkCSV(t, out, table{
			columns: columns,
			rows: [][]any{
				{"3", "Khan, Amina", "came back"},
				{"3", "Khan, Amina", "came back"},
				{"2", "Zoë Müller", ""},
				{"1", "山田太郎", nil},
			},
		})
	})
}

// The awkward directory is made here, not committed: Go refuses to package a
// module that has a quote mark in a file name, which would break go install.
func TestRun_PathWithSpacesAndQuote(t *testing.T) {
	data, err := os.ReadFile(testdataPath("files/contacts.csv"))
	if err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(t.TempDir(), "Amina's data files")
	if err := os.Mkdir(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	src := filepath.Join(dir, "it's the input.csv")
	if err := os.WriteFile(src, data, 0o644); err != nil {
		t.Fatal(err)
	}

	csvOut := filepath.Join(dir, "new folder", "it's the output.csv")
	runFile(t, "csv", src, "SELECT id, name FROM src WHERE id IN (1, 5) ORDER BY id", "csv", csvOut, 2)
	checkCSV(t, csvOut, table{
		columns: []string{"id", "name"},
		rows:    [][]any{{"1", "Khan, Amina"}, {"5", "O'Brien"}},
	})

	parquetOut := filepath.Join(dir, "new folder", "it's the output.parquet")
	runFile(t, "csv", src, "SELECT * FROM src ORDER BY id", "parquet", parquetOut, 5)
	checkParquet(t, parquetOut, contactsTable())
}

// contactsTable is what contacts.csv should hold once it is typed.
func contactsTable() table {
	return table{
		columns: []string{"id", "name", "note", "amount", "joined", "active"},
		types:   []string{"BIGINT", "VARCHAR", "VARCHAR", "DOUBLE", "DATE", "BOOLEAN"},
		rows: [][]any{
			{int64(1), "Khan, Amina", `said "hello", then left`, 1234.5, "2024-01-15", true},
			{int64(2), "Zoë Müller", "line one\nline two\n\nline four", -0.25, "2023-12-31", false},
			{int64(3), "山田太郎", "🦆 naïve café", 0.0, "2024-02-29", true},
			{int64(4), nil, nil, nil, nil, nil},
			{int64(5), "O'Brien", "  padded  ", 99.99, "1999-07-04", false},
		},
	}
}

func TestRun_UnevenCSVFailsWithoutOutput(t *testing.T) {
	out := filepath.Join(t.TempDir(), "out.csv")
	_, err := runner.Run(&config.Pipeline{
		Name:      t.Name(),
		Sources:   []config.Source{{Name: "src", Type: "csv", Path: testdataPath("files/uneven.csv")}},
		Transform: "SELECT * FROM src",
		Output:    config.Output{Type: "csv", Path: out},
	})
	if err == nil {
		t.Fatal("run succeeded, want an error")
	}
	for _, want := range []string{`"src"`, "uneven.csv", "more or fewer columns"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not contain %q", err, want)
		}
	}
	if _, err := os.Stat(out); !os.IsNotExist(err) {
		t.Errorf("output exists after a failed run (stat: %v)", err)
	}
}

// Another program replaces the source after the transform has read it.
func TestRun_CSVReplacedDuringRun(t *testing.T) {
	for now, wantErr := range map[string]bool{
		"b,a\n2,1\n":      true,
		"a,b\n1,2\n3,4\n": false, // rows added at the end
	} {
		dir := t.TempDir()
		in, out := filepath.Join(dir, "in.csv"), filepath.Join(dir, "out.csv")
		if err := os.WriteFile(in, []byte("a,b\n1,2\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		callOnLog(t, func(message string) {
			if strings.HasPrefix(message, "running validation") {
				if err := os.WriteFile(in, []byte(now), 0o644); err != nil {
					t.Error(err)
				}
			}
		})
		_, err := runner.Run(&config.Pipeline{
			Name:      t.Name(),
			Sources:   []config.Source{{Name: "src", Type: "csv", Path: in}},
			Transform: "SELECT * FROM src",
			Validate:  []config.Assertion{{Name: "one row", SQL: "SELECT count(*) FROM ({transform})", Expect: ptr(int64(1))}},
			Output:    config.Output{Type: "csv", Path: out},
		})
		if wantErr != (err != nil && strings.Contains(err.Error(), "changed during the run")) {
			t.Errorf("%q: error = %v, want one about a change: %v", now, err, wantErr)
		}
		if _, err := os.Stat(out); os.IsNotExist(err) != wantErr {
			t.Errorf("%q: stat output: %v, want no file: %v", now, err, wantErr)
		}
	}
}

func TestRun_HeaderOnlyCSV(t *testing.T) {
	out := filepath.Join(t.TempDir(), "out.csv")
	runFile(t, "csv", testdataPath("files/header_only.csv"), "SELECT * FROM src", "csv", out, 0)
	checkCSV(t, out, table{columns: []string{"id", "name"}})
}

// runFile runs a pipeline with one file source, named src.
func runFile(t *testing.T, inType, in, transform, outType, out string, wantRows int64) {
	t.Helper()
	result, err := runner.Run(&config.Pipeline{
		Name:      t.Name(),
		Sources:   []config.Source{{Name: "src", Type: inType, Path: in}},
		Transform: transform,
		Output:    config.Output{Type: outType, Path: out},
	})
	if err != nil {
		t.Fatal(err)
	}
	if result.RowsOut != wantRows {
		t.Errorf("RowsOut = %d, want %d", result.RowsOut, wantRows)
	}
}

// writeParquet makes the Parquet input with DuckDB directly, not with waddler.
func writeParquet(t *testing.T, path string) {
	t.Helper()
	_, err := openDuckDB(t).Exec(`COPY (
		SELECT * FROM (VALUES
			(1::BIGINT, 'Khan, Amina', 'said "hello", then left', 10.50::DECIMAL(10,2), TIMESTAMP '2024-01-15 08:30:00.123456'),
			(2, '山田太郎', 'line one' || chr(10) || 'line two', -0.01, TIMESTAMP '1969-12-31 23:59:59'),
			(3, NULL, NULL, NULL, NULL),
			(9223372036854775807, 'O''Brien', '', 99999999.99, TIMESTAMP '2024-02-29 00:00:00')
		) AS v(id, name, note, price, seen_at)
	) TO ` + quote(path) + ` (FORMAT PARQUET)`)
	if err != nil {
		t.Fatalf("write parquet input: %v", err)
	}
}

// checkCSV reads path twice. encoding/csv shares no code with DuckDB but cannot
// tell a null from an empty string; the DuckDB read can, because waddler writes
// a null as nothing and an empty string as "".
func checkCSV(t *testing.T, path string, want table) {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	records, err := csv.NewReader(f).ReadAll()
	if err != nil {
		t.Fatalf("parse output CSV: %v", err)
	}
	if len(records) == 0 {
		t.Fatal("output CSV has no header")
	}
	plain := table{columns: records[0]}
	for _, record := range records[1:] {
		row := make([]any, len(record))
		for i, cell := range record {
			row[i] = cell
		}
		plain.rows = append(plain.rows, row)
	}
	wantPlain := table{columns: want.columns}
	for _, wantRow := range want.rows {
		row := make([]any, len(wantRow))
		for i, cell := range wantRow {
			if cell == nil {
				cell = ""
			}
			row[i] = cell
		}
		wantPlain.rows = append(wantPlain.rows, row)
	}
	compare(t, "encoding/csv", plain, wantPlain)

	got := queryTable(t, "SELECT * FROM read_csv("+quote(path)+
		`, header = true, all_varchar = true, allow_quoted_nulls = false, delim = ',', quote = '"', escape = '"')`)
	got.types = nil // every column was read as text
	compare(t, "duckdb", got, want)
}

func checkParquet(t *testing.T, path string, want table) {
	t.Helper()
	compare(t, "duckdb", queryTable(t, "SELECT * FROM read_parquet("+quote(path)+")"), want)
}

func compare(t *testing.T, reader string, got, want table) {
	t.Helper()
	if !reflect.DeepEqual(got.columns, want.columns) {
		t.Errorf("%s: columns = %q, want %q", reader, got.columns, want.columns)
	}
	if !reflect.DeepEqual(got.types, want.types) {
		t.Errorf("%s: types = %q, want %q", reader, got.types, want.types)
	}
	if len(got.rows) != len(want.rows) {
		t.Fatalf("%s: got %d rows, want %d", reader, len(got.rows), len(want.rows))
	}
	for i := range want.rows {
		if !reflect.DeepEqual(got.rows[i], want.rows[i]) {
			t.Errorf("%s: row %d\n got %#v\nwant %#v", reader, i+1, got.rows[i], want.rows[i])
		}
	}
}

// queryTable runs query on a fresh DuckDB. Dates come back as YYYY-MM-DD text.
func queryTable(t *testing.T, query string) table {
	t.Helper()
	rows, err := openDuckDB(t).Query(query)
	if err != nil {
		t.Fatalf("read output: %v", err)
	}
	defer rows.Close()

	var got table
	columnTypes, err := rows.ColumnTypes()
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range columnTypes {
		got.columns = append(got.columns, c.Name())
		got.types = append(got.types, c.DatabaseTypeName())
	}
	for rows.Next() {
		row := make([]any, len(columnTypes))
		dest := make([]any, len(row))
		for i := range row {
			dest[i] = &row[i]
		}
		if err := rows.Scan(dest...); err != nil {
			t.Fatal(err)
		}
		for i, cell := range row {
			if d, ok := cell.(time.Time); ok {
				row[i] = d.Format(time.DateOnly)
			}
		}
		got.rows = append(got.rows, row)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return got
}

func openDuckDB(t *testing.T) *sql.DB {
	t.Helper()
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func quote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "''") + "'"
}
