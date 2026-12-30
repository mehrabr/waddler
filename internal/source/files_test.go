package source_test

import (
	"bytes"
	"compress/gzip"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/klauspost/compress/zstd"
	"github.com/mehrabr/waddler/internal/config"
	"github.com/mehrabr/waddler/internal/engine"
	"github.com/mehrabr/waddler/internal/source"
)

// readFile registers a file holding content as source "src" and returns its
// columns and rows as text, such as "a,b: 1,x / 2,y". A null reads as NULL.
func readFile(t *testing.T, kind, name, content string, options map[string]string) (string, error) {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	return readPath(t, kind, path, options)
}

func readPath(t *testing.T, kind, path string, options map[string]string) (string, error) {
	t.Helper()
	eng, err := engine.New()
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()
	if err := source.Register(eng, config.Source{Name: "src", Type: kind, Path: path, Options: options}); err != nil {
		return "", err
	}
	columns, err := eng.ScalarString("SELECT string_agg(column_name, ',') FROM (DESCRIBE src)")
	if err != nil {
		t.Fatal(err)
	}
	rows, err := eng.ScalarString(`SELECT coalesce(string_agg(row, ' / '), '') FROM (
		SELECT concat_ws(',', *COLUMNS(*)) AS row FROM (SELECT coalesce(COLUMNS(*)::VARCHAR, 'NULL') FROM src))`)
	if err != nil {
		t.Fatal(err)
	}
	return columns + ": " + rows, nil
}

func TestCSV_Loads(t *testing.T) {
	for name, c := range map[string]struct{ content, want string }{
		"comma":                     {"a,b\n1,x\n2,y\n", "a,b: 1,x / 2,y"},
		"semicolon, decimal commas": {"a;b\n1,5;x\n2,5;y\n", "a,b: 1,5,x / 2,5,y"},
		"tab":                       {"a\tb\n1\tx\n2\ty\n", "a,b: 1,x / 2,y"},
		"pipe":                      {"a|b\n1|x\n2|y\n", "a,b: 1,x / 2,y"},
		"quoted newline":            {"a,b\n1,\"x\n\ny\"\n2,z\n", "a,b: 1,x\n\ny / 2,z"},
		"quoted newline in CRLF":    {"a,b\r\n\"x\ny\",1\r\nz,2\r\n", "a,b: x\ny,1 / z,2"},
		"CRLF":                      {"a,b\r\n1,x\r\n2,y\r\n", "a,b: 1,x / 2,y"},
		"byte order mark":           {"\ufeffa,b\n1,x\n", "a,b: 1,x"},
		"no header":                 {"1,x\n2,y\n3,z\n", "column0,column1: 1,x / 2,y / 3,z"},
		"one column":                {"a\n1\n2\n", "a: 1 / 2"},
		"one column, quoted header": {"\"name, full\"\nbob\nal\n", "name, full: bob / al"},
		"trailing blank line":       {"a,b\n1,x\n\n", "a,b: 1,x"},
		"leading blank lines":       {"\n\na,b\n1,x\n2,y\n", "a,b: 1,x / 2,y"},
		"leading blank, one column": {"\na\n1\n2\n", "a: 1 / 2"},
		"leading blank, CRLF":       {"\r\nname\r\nbob\r\nal\r\n", "name: bob / al"},
		"header that starts with #": {"#id,name\n1,x\n2,y\n", "#id,name: 1,x / 2,y"},
		"apostrophes":               {"id,note\n1,'tis the season\n2,the Joneses'\n3,z\n4,w\n", "id,note: 1,'tis the season / 2,the Joneses' / 3,z / 4,w"},
		"single quotes stay":        {"a,b\n1,'x'\n2,'y'\n", "a,b: 1,'x' / 2,'y'"},
		"backslash before a quote":  {"a,b\n1,\"say \\\"hi, x\\\"\"\n2,z\n", "a,b: 1,say \"hi, x\" / 2,z"},
		"header only":               {"a,b\n", "a,b: "},
		"values that start with #":  {"id,tag\n#1,x\n#2,y\n3,z\n", "id,tag: #1,x / #2,y / 3,z"},
		"empty cells":               {"a,b\n,\n1,2\n", "a,b: NULL,NULL / 1,2"},
	} {
		t.Run(name, func(t *testing.T) {
			got, err := readFile(t, "csv", "in.csv", c.content, nil)
			if err != nil {
				t.Fatal(err)
			}
			if got != c.want {
				t.Errorf("got  %q\nwant %q", got, c.want)
			}
		})
	}
}

func TestFile_Fails(t *testing.T) {
	const uneven, empty = "more or fewer columns", "the file is empty"
	evenRows := "a,b\n" + strings.Repeat("1,2\n", 30000) // longer than the sniffer's sample
	for name, c := range map[string]struct{ kind, content, want string }{
		"short and long rows":       {"csv", "a,b\n1,2\n3\n4,5,6\n", uneven},
		"short and long, semicolon": {"csv", "a;b\n1;2\n3\n4;5;6\n", uneven},
		"short row":                 {"csv", "a,b\n1,2\n3\n", uneven},
		"long row":                  {"csv", "a,b\n1,2\n3,4,5\n", uneven},
		"short row, tab":            {"csv", "a\tb\n1\t2\n3\n", uneven},
		"short row under a comment": {"csv", "# x\na,b\n1,2\n3\n", uneven},
		"header too short":          {"csv", "a,b\n1,2,3\n4,5,6\n", uneven},
		"header too long":           {"csv", "a,b,c\n1,2\n3,4\n", uneven},
		"# rows, one uneven":        {"csv", "issue,title\n#101,crash\n#102,slow\n# 2 issues\n", "line 1 has"},
		"# row is short":            {"csv", "channel,members\n#general,5\n#random\nops,3\n", "comment"},
		"# header and a comment":    {"csv", "#id,name\n1,x\n# note\n2,y\n", "comment"},
		"uneven, one-column header": {"csv", "a\n1,2\n3\n", "line 2 has"},
		"uneven under a title":      {"csv", "My report\nid,name\n1,x\n2\n", "line 2 has"},
		"one column with commas":    {"csv", "note\nhello, world\nplain\n", "set delim"},
		"comment above the header":  {"csv", "# made by x\na,b\n1,x\n", "skip"},
		"comma in single quotes":    {"csv", "a,b\n1,'x,y'\n2,z\n", uneven},
		"title above the header":    {"csv", "My report\na,b\n1,x\n2,y\n", uneven},
		"short row after sample":    {"csv", evenRows + "3\n", "Line: 30002"},
		"long row after sample":     {"csv", evenRows + "3,4,5\n", "Line: 30002"},
		"zero-byte CSV":             {"csv", "", empty},
		"whitespace CSV":            {"csv", " \n\t\n\n", empty},
		"byte order mark only":      {"csv", "\ufeff", empty},
		"zero-byte JSON":            {"json", "", empty},
		"cut JSON array":            {"json", `[{"a":1},{"a":2},`, "no closing ]"},
		"cut JSON array, newlines":  {"json", "[\n{\"a\":1},\n{\"a\":2},\n", "no closing ]"},
		"cut JSON array, large":     {"json", "[" + strings.Repeat("{\"a\":1},\n", 100000), "no closing ]"},
		"whitespace JSON":           {"json", " \n\t\n\n", empty},
	} {
		t.Run(name, func(t *testing.T) {
			got, err := readFile(t, c.kind, "in.dat", c.content, nil)
			if err == nil {
				t.Fatalf("loaded as %q, want an error", got)
			}
			for _, want := range []string{`source "src"`, "in.dat", c.want} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("error %q does not contain %q", err, want)
				}
			}
		})
	}
}

func TestCSV_Options(t *testing.T) {
	type options map[string]string
	for name, c := range map[string]struct {
		content string
		options options
		want    string // rows, or part of an error
	}{
		"skip a title":               {"My report\na,b\n1,x\n", options{"skip": "1"}, "a,b: 1,x"},
		"skip a title and a blank":   {"My report\n\na,b\n1,x\n", options{"skip": "1"}, "a,b: 1,x"},
		"skip, one column, CRLF":     {"T\r\nname\r\nbob\r\nal\r\n", options{"skip": "1"}, "name: bob / al"},
		"skip leaves uneven rows":    {"T\na,b\n1,x\n2\n", options{"skip": "1"}, "line 2 has"},
		"skip leaves nothing":        {"a,b\n1,x\n", options{"skip": "2"}, "no rows after skip"},
		"comment":                    {"# x\na,b\n1,x\n# note\n2,y\n", options{"comment": "#"}, "a,b: 1,x / 2,y"},
		"skip and comment":           {"T\n# x\n\n# y\na,b\n1,x\n", options{"skip": "1", "comment": "#"}, "a,b: 1,x"},
		"comment and quotes":         {"# x\na;b\n1;\"p;\"\"q\"\"\"\n", options{"comment": "#"}, `a,b: 1,p;"q"`},
		"comment, one quoted column": {"# x\nnote\n\"l1\nl2, z\"\nend\n", options{"comment": "#"}, "note: l1\nl2, z / end"},
		"delim":                      {"a^b\n1^x\n", options{"delim": "^"}, "a,b: 1,x"},
		"delim that is a quote":      {"a'b\n1'x\n", options{"delim": "'"}, "a,b: 1,x"},
		"delim for one column":       {"note\nhello, world\nplain\n", options{"delim": `\t`}, "note: hello, world / plain"},
		"delim with uneven rows":     {"a\n1,2\n3\n", options{"delim": ","}, "more or fewer columns"},
		"skip is not a number":       {"a\n1\n", options{"skip": "one"}, "option skip"},
		"skip is negative":           {"a\n1\n", options{"skip": "-1"}, "option skip"},
		"comment is too long":        {"a\n1\n", options{"comment": "//"}, "option comment"},
		"comment is empty":           {"a\n1\n", options{"comment": ""}, "option comment"},
		"delim is too long":          {"a\n1\n", options{"delim": "||"}, "option delim"},
		"comment is NUL":             {"a\n1\n", options{"comment": "\x00"}, "option comment"},
		"delim is NUL":               {"a\n1\n", options{"delim": "\x00"}, "option delim"},
		"unknown option is named":    {"a\n1\n", options{"header": "true"}, `unknown csv option "header"`},
	} {
		t.Run(name, func(t *testing.T) {
			got, err := readFile(t, "csv", "in.csv", c.content, c.options)
			if err != nil {
				got = err.Error()
			}
			if got != c.want && (err == nil || !strings.Contains(got, c.want)) {
				t.Errorf("got  %q\nwant %q", got, c.want)
			}
		})
	}
}

func zipped(t *testing.T, content string) string {
	t.Helper()
	var out bytes.Buffer
	w := gzip.NewWriter(&out)
	if _, err := w.Write([]byte(content)); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return out.String()
}

func zstdPacked(t *testing.T, content string) string {
	t.Helper()
	w, err := zstd.NewWriter(nil)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	return string(w.EncodeAll([]byte(content), nil))
}

func TestFile_DamagedPacked(t *testing.T) {
	rows := "id,n\n"
	for i := range 1000 {
		rows += fmt.Sprintf("%d,%d\n", i, i*7919%1000)
	}
	// Two frames, one after the other, as `cat a.zst b.zst` makes. The cut is in the second.
	half := strings.Index(rows, "\n500,") + 1
	for file, whole := range map[string]string{
		"in.csv.gz":   zipped(t, rows),
		"in.csv.zst":  zstdPacked(t, rows[:half]) + zstdPacked(t, rows[half:]),
		"in.json.zst": zstdPacked(t, strings.Repeat("{\"id\":1}\n", 1000)),
	} {
		if got, err := readFile(t, strings.Split(file, ".")[1], file, whole, nil); err != nil || strings.Count(got, " / ") != 999 {
			t.Fatalf("whole %s: %d separators, error %v", file, strings.Count(got, " / "), err)
		}
		corrupt := []byte(whole)
		corrupt[len(corrupt)-1] ^= 1 // in the length for gzip, in the checksum for zstd
		for name, content := range map[string]string{"cut": whole[:len(whole)*6/10], "corrupt": string(corrupt)} {
			if _, err := readFile(t, strings.Split(file, ".")[1], file, content, nil); err == nil || !strings.Contains(err.Error(), "cut off or corrupt") {
				t.Errorf("%s %s: error = %v, want cut off or corrupt", name, file, err)
			}
		}
	}
}

func TestFile_OptionsAreForCSV(t *testing.T) {
	for _, kind := range []string{"json", "parquet"} {
		_, err := readFile(t, kind, "in."+kind, "{}", map[string]string{"skip": "1"})
		if err == nil || !strings.Contains(err.Error(), `option "skip" is not supported for `+kind) {
			t.Errorf("%s: error = %v, want one that names the option", kind, err)
		}
	}
}

func TestJSON_Loads(t *testing.T) {
	for name, c := range map[string]struct{ content, want string }{
		"no rows.json": {"[]\n", "json: "},
		"array.json":   {"\n[{\"a\":1},\n{\"a\":2}]\n", "a: 1 / 2"},
		"lines.json":   {"{\"a\":1}\n{\"a\":2}\n", "a: 1 / 2"},
		"zip.json.gz":  {zipped(t, `[{"a":1},{"a":2}]`), "a: 1 / 2"},
		"in.json.zst":  {zstdPacked(t, `[{"a":1},{"a":2}]`), "a: 1 / 2"},
	} {
		t.Run(name, func(t *testing.T) {
			got, err := readFile(t, "json", name, c.content, nil)
			if err != nil {
				t.Fatal(err)
			}
			if got != c.want {
				t.Errorf("got %q, want %q", got, c.want)
			}
		})
	}
}

// fixAllJSON makes waddler treat every JSON file in this test as a large one.
func fixAllJSON(t *testing.T) {
	size := *source.LargeJSON
	*source.LargeJSON = 0
	t.Cleanup(func() { *source.LargeJSON = size })
}

// registerJSON registers content as a source and returns the path of its file.
func registerJSON(t *testing.T, eng *engine.Engine, name, file, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), file)
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := source.Register(eng, config.Source{Name: name, Type: "json", Path: path}); err != nil {
		t.Fatal(err)
	}
	return path
}

// DuckDB reads the whole file to detect the types. It must not do that again each
// time the transform uses the source, so the types stay when the file changes.
func TestJSON_TypesAreDetectedOnce(t *testing.T) {
	fixAllJSON(t)
	eng := newEngine(t)
	path := registerJSON(t, eng, "src", "in.json", `{"v":1.5,"d":"2024-01-02","t":"2024-01-02T10:30:00Z","n":{"x":[1.5]}}`+"\n")
	if err := os.WriteFile(path, []byte(`{"v":2,"d":"2025-01-02","t":"2025-01-02T10:30:00Z","n":{"x":[2]}}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	got, err := eng.ScalarString("SELECT concat_ws(' / ', typeof(v), v, d, t, typeof(n), n) FROM src")
	if err != nil {
		t.Fatal(err)
	}
	if want := "DOUBLE / 2.0 / 2025-01-02 / 2025-01-02 10:30:00 / STRUCT(x DOUBLE[]) / {'x': [2.0]}"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}

// Without an estimate from the file, DuckDB takes every JSON file for 42 rows, and
// can choose a slow join. It also reads a small file on several threads, out of order.
func TestJSON_RowsAreEstimated(t *testing.T) {
	fixAllJSON(t)
	eng := newEngine(t)
	registerJSON(t, eng, "src", "in.json", strings.Repeat("{\"a\":1,\"b\":2}\n", 1000))
	var key, plan string
	if err := eng.QueryRow("EXPLAIN SELECT a FROM src", &key, &plan); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(plan, "~1,000 rows") {
		t.Errorf("the plan does not expect 1,000 rows:\n%s", plan)
	}
}

// Written-out types would change these values or lose them, without an error.
func TestJSON_ValuesThatNeedDetection(t *testing.T) {
	fixAllJSON(t)
	for name, c := range map[string]struct{ content, want string }{
		"time zone":            {`{"t":"2024-01-01T10:00:00+05:00"}`, "t: 2024-01-01 05:00:00"},
		"late time zone":       {strings.Repeat(`{"t":"2024-01-01T10:00:00Z"}`+"\n", 2) + `{"t":"2024-01-01T10:00:00+05:00"}`, "t: 2024-01-01 10:00:00 / 2024-01-01 10:00:00 / 2024-01-01 05:00:00"},
		"two-digit year":       {`{"d":"24-01-31"}`, "d: 2024-01-31"},
		"day first":            {`{"d":"31-01-2024"}`, "d: 2024-01-31"},
		"date in an object":    {`{"o":{"d":"24-01-31"}}`, "o: {'d': 2024-01-31}"},
		"times in a list":      {`{"l":["2024-01-01T10:00:00+05:00"]}`, "l: ['2024-01-01 05:00:00']"},
		"names equal but case": {`{"a":1,"A":2}`, "a,A_1: 1,2"},
		"names alike, 2 rows":  {`{"a":1}` + "\n" + `{"A":2}`, "a,A_1: 1,NULL / NULL,2"},
		"name taken":           {`{"a":1,"a_1":2,"A":3}`, "a,a_1,A_1_1: 1,2,3"},
		"no name":              {`{"b":1,"":2}`, "b,C1: 1,2"},
		"no name in an object": {`{"o":{"":1}}`, "o: (1)"},
		"not objects":          {"1\n2\n", "json: 1 / 2"},
		"objects and numbers":  {`{"a":1}` + "\n2\n", `json: {"a":1} / 2`},
	} {
		t.Run(name, func(t *testing.T) {
			got, err := readFile(t, "json", "in.json", c.content, nil)
			if err != nil {
				t.Fatal(err)
			}
			if got != c.want {
				t.Errorf("got %q, want %q", got, c.want)
			}
		})
	}
}

// The types come from a list of the tables in every attached database: with a remote
// one that can be slow or fail. DuckDB expects a wrong number of rows in a packed
// file, and in one that starts with short or long rows.
func TestJSON_ViewsThatStay(t *testing.T) {
	short, long := strings.Repeat("{\"a\":1}\n", 3000), strings.Repeat("{"+strings.Repeat(" ", 100)+"\"a\":1}\n", 3000)
	for name, c := range map[string]struct {
		file, content, setup string
		stays                bool
	}{
		"plain":             {"in.json", short, "SELECT 1", false},
		"long rows first":   {"in.json", long + short, "SELECT 1", true},
		"short rows first":  {"in.json", short + long, "SELECT 1", true},
		"attached database": {"in.json", short, "ATTACH ':memory:' AS other", true},
		"gzip":              {"in.json.gz", zipped(t, short), "SELECT 1", true},
		"zstd":              {"in.json.zst", zstdPacked(t, short), "SELECT 1", true},
	} {
		t.Run(name, func(t *testing.T) {
			fixAllJSON(t)
			eng := newEngine(t)
			if err := eng.Exec(c.setup); err != nil {
				t.Fatal(err)
			}
			registerJSON(t, eng, "src", c.file, c.content)
			if stays := !viewHasTypes(t, eng); stays != c.stays {
				t.Errorf("the view stays: %v, want %v", stays, c.stays)
			}
		})
	}
	t.Run("32 MB", func(t *testing.T) {
		for size, want := range map[int]bool{32 << 20: false, 32<<20 + 32: true} {
			eng := newEngine(t)
			registerJSON(t, eng, "src", "in.json", strings.Repeat("{\"a\":\"01234567890123456789012\"}\n", size/32))
			if got := viewHasTypes(t, eng); got != want {
				t.Errorf("%d bytes: the view has types: %v, want %v", size, got, want)
			}
		}
	})
}

func viewHasTypes(t *testing.T, eng *engine.Engine) bool {
	t.Helper()
	view, err := eng.ScalarString("SELECT sql FROM duckdb_views() WHERE view_name = 'src'")
	if err != nil {
		t.Fatal(err)
	}
	return strings.Contains(view, "columns")
}

// Joined rows come in the order of the source that DuckDB expects to be larger.
// Here a starts with short rows, which must not make it look larger than b.
func TestJSON_JoinedRowsKeepTheirOrder(t *testing.T) {
	fixAllJSON(t)
	eng := newEngine(t)
	var a, b strings.Builder
	for i := range 20_000 {
		note := ""
		if i > 3000 {
			note = strings.Repeat("x", 100)
		}
		fmt.Fprintf(&a, "{\"id\":%d,\"note\":\"%s\"}\n", i, note)
	}
	for i := range 25_000 {
		fmt.Fprintf(&b, "{\"id\":%d}\n", 24_999-i)
	}
	registerJSON(t, eng, "a", "a.json", a.String())
	registerJSON(t, eng, "b", "b.json", b.String())
	got, err := eng.ScalarString("SELECT string_agg(id, ' ') FROM (SELECT id FROM a JOIN b USING (id) LIMIT 3)")
	if err != nil {
		t.Fatal(err)
	}
	if want := "19999 19998 19997"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}

// DuckDB has views of its own with these names.
func TestJSON_NamedLikeASystemView(t *testing.T) {
	fixAllJSON(t)
	for _, name := range []string{"sqlite_master", "duckdb_columns", "duckdb_views", "pragma_database_list"} {
		eng := newEngine(t)
		registerJSON(t, eng, name, "in.json", `{"a":1,"b":"x"}`+"\n")
		got, err := eng.ScalarString("SELECT string_agg(column_name, ',') FROM (DESCRIBE main." + name + ")")
		if err != nil {
			t.Fatal(err)
		}
		if got != "a,b" {
			t.Errorf("%s has the columns %q, want a,b", name, got)
		}
	}
}

func TestFile_Directory(t *testing.T) {
	for _, kind := range []string{"csv", "json"} {
		_, err := readPath(t, kind, t.TempDir(), nil)
		if err == nil || !strings.Contains(err.Error(), "directory") {
			t.Errorf("%s: error = %v, want one about a directory", kind, err)
		}
	}
}

// DuckDB chooses column types from the first 20480 rows, and changed later values
// that did not fit, without an error.
func TestFile_LateValuesAreKept(t *testing.T) {
	const early = 30_000
	for name, tc := range map[string]struct{ kind, early, late, want string }{
		"csv decimal":       {"csv", "1\n", "1.5\n", "1.5"},
		"csv time of day":   {"csv", "2024-01-01\n", "2024-01-02 10:30:00\n", "2024-01-02 10:30:00"},
		"csv time zone":     {"csv", "2024-01-01 10:00:00\n", "2024-01-01 10:00:00+05\n", "2024-01-01 10:00:00+05"},
		"csv short time":    {"csv", "\"\"\n", "2024-01-02 1:3:5+05\n", "2024-01-02 1:3:5+05"},
		"csv endless date":  {"csv", "2024-01-01\n", "infinity\n", "infinity"},
		"csv evening":       {"csv", "01/02/2024 10:30:00 AM\n", "01/02/2024 10:30:00 PM\n", "2024-01-02 22:30:00"},
		"csv leading zero":  {"csv", "1\n", "007\n", "007"},
		"csv text":          {"csv", "1\n", "n/a\n", "n/a"},
		"json decimal":      {"json", `{"v":1}` + "\n", `{"v":1.5}`, "1.5"},
		"json not a truth":  {"json", `{"v":true}` + "\n", `{"v":2}`, "2"},
		"json nested value": {"json", `{"v":{"n":1}}` + "\n", `{"v":{"n":1.5}}`, "{'n': 1.5}"},
	} {
		t.Run(name, func(t *testing.T) {
			header := ""
			if tc.kind == "csv" {
				header = "v\n"
			}
			got, err := readFile(t, tc.kind, "in."+tc.kind, header+strings.Repeat(tc.early, early)+tc.late, nil)
			if err != nil {
				t.Fatal(err)
			}
			if values := strings.Split(got, " / "); len(values) != early+1 || values[early] != tc.want {
				t.Errorf("%d values, the last is %q, want %d and %q", len(values), values[len(values)-1], early+1, tc.want)
			}
		})
	}
}

// The header is found in the start of the file, whatever comes later.
func TestFile_LateValuesDoNotMoveTheHeader(t *testing.T) {
	for content, want := range map[string]string{
		"note,2020\n" + strings.Repeat(",5\n", 30_000) + "bob,7\n": "note,2020: ",
		strings.Repeat("1,x\n", 30_000) + "007,x\n":                "column0,column1: 1,x / 1,x",
	} {
		got, err := readFile(t, "csv", "in.csv", content, nil)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.HasPrefix(got, want) {
			t.Errorf("got %.40q, want it to start with %q", got, want)
		}
	}
}

// Each name is also a DuckDB pattern that matches the decoy next to it.
func TestFile_NameIsNotAPattern(t *testing.T) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for name, decoy := range map[string]string{
		"data[1]": "data1", "data*": "data2", "data?": "data3", "[x]*?/in": "x_y/in", `a\b[1]`: "a/b1", `a\*?`: "a/bc",
	} {
		for _, kind := range []string{"csv", "json", "parquet"} {
			t.Run(kind+" "+strings.ReplaceAll(name, "/", "_"), func(t *testing.T) {
				dir := t.TempDir()
				for file, value := range map[string]string{name: "right", decoy: "wrong"} {
					path := filepath.Join(dir, file+"."+kind)
					if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
						t.Fatal(err)
					}
					// Written under a plain name first, so only waddler handles the odd one.
					plain := filepath.Join(dir, "plain")
					if _, err := db.Exec("COPY (SELECT '" + value + "' AS n) TO '" + plain + "' (FORMAT " + kind + ")"); err != nil {
						t.Fatal(err)
					}
					if err := os.Rename(plain, path); err != nil {
						t.Fatal(err)
					}
				}
				got, err := readPath(t, kind, filepath.Join(dir, name+"."+kind), nil)
				if err != nil {
					t.Fatal(err)
				}
				if got != "n: right" {
					t.Errorf("got %q, want %q", got, "n: right")
				}
			})
		}
	}
}
