package source_test

import (
	"bytes"
	"compress/gzip"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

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
	if err := source.Register(eng, config.Source{Name: "src", Type: kind, Path: path, Options: options, SQL: []string{"FROM src"}}); err != nil {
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
		"repeated and empty names":  {"a,a,A,,\" b \"\n1,2,3,4,5\n", "a,a_1,A_2,column3,b: 1,2,3,4,5"},
		"names with quotes":         {"it's,\"a\"\"b\",select\n1,2,3\n", "it's,a\"b,select: 1,2,3"},
		"name with a zero byte":     {"a,b\x00c\n1,2\n", "a,b\x00c: 1,2"},
		"CR":                        {"a,b\r1,x\r2,y\r", "a,b: 1,x / 2,y"},
		"doubled quotes":            {"a,b\n1,\"say \"\"hi\"\"\"\n", "a,b: 1,say \"hi\""},
		"day before month":          {"a,b,c\n1,31/01/2024,31.01.2024 10:30:00\n", "a,b,c: 1,2024-01-31,2024-01-31 10:30:00"},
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
		"not UTF-8 after sample":    {"csv", "a,b\n" + strings.Repeat("1,x\n", 30000) + "2,caf\xe9\n", "Line: 30002"},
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
	if err := source.Register(eng, config.Source{Name: name, Type: "json", Path: path, SQL: []string{"FROM src"}}); err != nil {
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

// Written-out types would change these values or lose them, without an error.
func TestJSON_ValuesThatNeedDetection(t *testing.T) {
	fixAllJSON(t)
	for name, c := range map[string]struct{ content, want string }{
		"time zone":            {`{"t":"2024-01-01T10:00:00+05:00"}`, "t: 2024-01-01 05:00:00"},
		"late time zone":       {strings.Repeat(`{"t":"2024-01-01T10:00:00Z"}`+"\n", 2) + `{"t":"2024-01-01T10:00:00+05:00"}`, "t: 2024-01-01T10:00:00Z / 2024-01-01T10:00:00Z / 2024-01-01T10:00:00+05:00"},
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
			got, err := readFile(t, "json", "in.json", c.content+"\n", nil)
			if err != nil {
				t.Fatal(err)
			}
			if got != c.want {
				t.Errorf("got %q, want %q", got, c.want)
			}
		})
	}
}

// Each of these could give rows in another order with the types written out. A database
// that is attached is not asked for its tables: that can be slow or fail.
func TestJSON_ViewsThatStay(t *testing.T) {
	const lines = "{\"a\":1}\n{\"a\":2}\n"
	for name, c := range map[string]struct {
		file, content, setup string
		types                bool
	}{
		"lines":             {"in.json", lines, "SELECT 1", true},
		"array":             {"in.json", `[{"a":1},{"a":2}]`, "SELECT 1", true},
		"no last break":     {"in.json", strings.TrimSpace(lines), "SELECT 1", false},
		"attached database": {"in.json", lines, "ATTACH ':memory:' AS other", false},
		"gzip":              {"in.json.gz", zipped(t, lines), "SELECT 1", false},
		"zstd":              {"in.json.zst", zstdPacked(t, lines), "SELECT 1", false},
		"zstd, two frames":  {"in.json.zst", zstdPacked(t, lines) + "\x50\x2a\x4d\x18\x01\x00\x00\x00\n", "SELECT 1", false}, // ends with a line break
	} {
		t.Run(name, func(t *testing.T) {
			fixAllJSON(t)
			eng := newEngine(t)
			if err := eng.Exec(c.setup); err != nil {
				t.Fatal(err)
			}
			registerJSON(t, eng, "src", c.file, c.content)
			if got := viewHasTypes(t, eng); got != c.types {
				t.Errorf("the view has types: %v, want %v", got, c.types)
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

// DuckDB takes a file with written-out types for 42 rows. That changes its joins, and
// makes it sort a whole file for ORDER BY with a LIMIT over 5000.
func TestJSON_SQLThatKeepsTheView(t *testing.T) {
	fixAllJSON(t)
	path := filepath.Join(t.TempDir(), "in.json")
	if err := os.WriteFile(path, []byte("{\"a\":1}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	for sql, want := range map[string]bool{
		"SELECT a, sum(a), ' join ' FROM src GROUP BY ALL ORDER BY a -- , src\n;":  true,
		"WITH x AS (FROM src) SELECT 1 FROM (FROM x) UNION ALL FROM src":           true,
		"SELECT a, row_number() OVER (ORDER BY a) FROM src LIMIT 5":                true,
		"SELECT * FROM src JOIN d USING (a)":                                       false,
		"SELECT * FROM src, d":                                                     false,
		"SELECT * FROM (SELECT 1 FROM src, d)":                                     false,
		"WITH x AS (SELECT 1 FROM src, d) FROM x":                                  false,
		"FROM src UNION ALL (SELECT src.* FROM src, d)":                            false,
		"FROM src WHERE a IN (FROM d)":                                             false,
		"FROM src WHERE EXISTS (FROM d)":                                           false,
		"SELECT a, (SELECT max(a) FROM d) FROM src":                                false,
		"FROM src EXCEPT FROM d":                                                   false,
		"FROM src INTERSECT FROM d":                                                false,
		"WITH RECURSIVE x AS (FROM src UNION ALL FROM x WHERE a < 0) FROM x":       false,
		"FROM src USING SAMPLE 1":                                                  false,
		"FROM read_json('other.json')":                                             false,
		"PIVOT src ON a USING count(*)":                                            false,
		"not sql":                                                                  false,
		"FROM src ORDER BY a LIMIT 5000":                                           true,
		"FROM src ORDER BY a LIMIT 5001":                                           false,
		"FROM src ORDER BY a LIMIT 4000 OFFSET 1000":                               true,
		"FROM src ORDER BY a LIMIT 4000 OFFSET 1001":                               false,
		"FROM src ORDER BY a FETCH FIRST 5001 ROWS ONLY":                           false,
		"FROM src ORDER BY a OFFSET 1":                                             false,
		"FROM src ORDER BY a LIMIT 1%":                                             false,
		"FROM src ORDER BY a LIMIT 5000 + 1":                                       false,
		"FROM src ORDER BY a LIMIT '9000'":                                         false,
		"FROM src ORDER BY a LIMIT 9000000000":                                     false,
		"FROM src ORDER BY ALL LIMIT 5001":                                         false,
		"FROM (FROM src ORDER BY a) LIMIT 5001":                                    false,
		"SELECT 1 FROM (FROM src ORDER BY a LIMIT 5001)":                           false,
		"WITH x AS (FROM src ORDER BY a LIMIT 5001) FROM x LIMIT 5":                false,
		"(FROM src ORDER BY a LIMIT 5) UNION ALL (FROM src ORDER BY a LIMIT 5001)": false,
		"FROM src LIMIT 5001":                                                      true,
		"SELECT a, 'x LIMIT 9999' FROM src ORDER BY a":                             true,
	} {
		for _, statements := range [][]string{{sql}, {"FROM src", sql}} { // as the transform, and as a check
			eng := newEngine(t)
			if err := source.Register(eng, config.Source{Name: "src", Type: "json", Path: path, SQL: statements}); err != nil {
				t.Fatal(err)
			}
			if got := viewHasTypes(t, eng); got != want {
				t.Errorf("%s: the view has types: %v, want %v", sql, got, want)
			}
		}
	}
}

// DuckDB splits a file over 32 MB between threads. The pieces must stay the same, or
// list() gives another order and a sum of decimals other last digits.
func TestJSON_LargeFileIsSplitAsBefore(t *testing.T) {
	var lines strings.Builder
	for i := range 340_000 {
		fmt.Fprintf(&lines, "{\"id\":%d,\"note\":\"%s\"}\n", i, strings.Repeat("x", 100))
	}
	path := filepath.Join(t.TempDir(), "in.json")
	if err := os.WriteFile(path, []byte(lines.String()), 0o644); err != nil {
		t.Fatal(err)
	}
	starts := func(statements ...string) string {
		eng := newEngine(t)
		if err := source.Register(eng, config.Source{Name: "src", Type: "json", Path: path, SQL: statements}); err != nil {
			t.Fatal(err)
		}
		if got, want := viewHasTypes(t, eng), len(statements) > 0; got != want {
			t.Fatalf("the view has types: %v, want %v", got, want)
		}
		// The threads finish in any order, so sort the pieces.
		got, err := eng.ScalarString(`SELECT list(id ORDER BY id)::VARCHAR FROM (SELECT unnest(l) AS id, unnest([NULL] || l) AS before
			FROM (SELECT list(id) AS l FROM src)) WHERE id != before + 1 OR before IS NULL`)
		if err != nil {
			t.Fatal(err)
		}
		return got
	}
	for range 5 {
		if old, now := starts(), starts("FROM src"); old != now && old != "[0]" && now != "[0]" { // [0] is one thread
			t.Errorf("pieces start at %s, before at %s", now, old)
		}
	}
}

// The size and the time of a changed file can be the same as before.
func TestJSON_NoticesAChangedFile(t *testing.T) {
	fixAllJSON(t)
	rows := strings.Repeat("{\"a\":  0}\n", 10_000) // more than the 64 KB that are compared
	const whole, half = "{\"a\":100}\n", "{\"a\":2.5}\n"
	before := whole + rows
	late := before[:len(before)-len(half)] + half // the same size
	for name, c := range map[string]struct {
		change func(path string) error
		want   string
	}{
		"nothing": {func(string) error { return nil }, "BIGINT 100"},
		"time": {func(path string) error {
			return errors.Join(os.WriteFile(path, []byte(late), 0o644), os.Chtimes(path, time.Time{}, time.Unix(1, 0)))
		}, "DOUBLE 102.5"},
		"size, not time": {func(path string) error { return writeWithTime(path, before+half, path) }, "DOUBLE 102.5"},
		"start only":     {func(path string) error { return writeWithTime(path, half+rows, path) }, "DOUBLE 2.5"},
		"another file": {func(path string) error {
			return errors.Join(writeWithTime(path+"2", late, path), os.Rename(path+"2", path))
		}, "DOUBLE 102.5"},
	} {
		t.Run(name, func(t *testing.T) {
			eng := newEngine(t)
			path := registerJSON(t, eng, "src", "in.json", before)
			if err := c.change(path); err != nil {
				t.Fatal(err)
			}
			// After the file is read a change is an error, unless the view is up to date.
			err := eng.Unchanged()
			if changed := err != nil && strings.Contains(err.Error(), "changed during the run"); changed != (name != "nothing") {
				t.Errorf("after the read: error = %v", err)
			}
			if err := errors.Join(eng.Refresh(), eng.Unchanged()); err != nil {
				t.Error(err)
			}
			got, err := eng.ScalarString("SELECT any_value(typeof(a)) || ' ' || sum(a) FROM src")
			if err != nil || strings.TrimSuffix(got, ".0") != c.want {
				t.Errorf("got %q, error %v, want %q", got, err, c.want)
			}
		})
	}
}

func TestJSON_GoneBeforeTheTransform(t *testing.T) {
	fixAllJSON(t)
	eng := newEngine(t)
	path := registerJSON(t, eng, "src", "in.json", "{\"a\":1}\n")
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := eng.Refresh(); err == nil || !strings.HasPrefix(err.Error(), `source "src": `) || !strings.Contains(err.Error(), path) {
		t.Errorf("error = %v, want one that names the source and the file", err)
	}
}

// writeWithTime writes a file and gives it the modification time that like has.
func writeWithTime(path, content, like string) error {
	info, err := os.Stat(like)
	if err != nil {
		return err
	}
	return errors.Join(os.WriteFile(path, []byte(content), 0o644), os.Chtimes(path, time.Time{}, info.ModTime()))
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
		"csv after nothing": {"csv", "\"\"\n", "2024-01-02\n", "2024-01-02"},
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

// Each timestamp column is checked for time zones by itself.
func TestCSV_TimeZoneInOneColumn(t *testing.T) {
	const early = 30_000
	content := "a,b,c\n" + strings.Repeat("2024-01-01 10:00:00,2024-01-01 10:00:00,2024-01-01 10:00:00\n", early) +
		"2024-01-01T11:00:00,2024-01-01 11:00:00+05,2024-01-01T11:00:00\n"
	got, err := readFile(t, "csv", "in.csv", content, nil)
	if err != nil {
		t.Fatal(err)
	}
	const want = "2024-01-01 11:00:00,2024-01-01 11:00:00+05,2024-01-01 11:00:00"
	if values := strings.Split(got, " / "); len(values) != early+1 || values[early] != want {
		t.Errorf("%d rows, the last is %q, want %d and %q", len(values), values[len(values)-1], early+1, want)
	}
}

// DuckDB takes about 30 ms to detect the format of a file, even a small one. Every
// read_csv_auto statement does it, and so does read_csv without auto_detect = false.
func TestCSV_FormatIsDetectedOnce(t *testing.T) {
	eng, err := engine.New()
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()
	if err := eng.Exec("CALL enable_logging('QueryLog')"); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "in.csv")
	if err := os.WriteFile(path, []byte("a,b,c\n1,2024-01-01T10:00:00,2024-01-01T10:00:00\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := source.Register(eng, config.Source{Name: "src", Type: "csv", Path: path}); err != nil {
		t.Fatal(err)
	}
	const reads = "SELECT count(*) FROM duckdb_logs WHERE type = 'QueryLog' AND contains(message, 'in.csv') AND "
	if n, err := eng.ScalarInt64(reads + "NOT contains(message, 'auto_detect = false')"); err != nil || n != 1 {
		t.Errorf("%d statements detect the format, error %v, want 1", n, err)
	}
	if n, err := eng.ScalarInt64(reads + "contains(message, 'regexp_matches(\"')"); err != nil || n != 1 {
		t.Errorf("%d statements look for time zones, error %v, want 1 for both columns", n, err)
	}
	if n, err := eng.ScalarInt64(reads + "contains(message, 'FROM sniff_csv(') AND NOT contains(message, 'sample_size = ')"); err != nil || n != 0 {
		t.Errorf("%d statements leave the sample size to DuckDB, error %v, want 0", n, err)
	}
	// The view is read again by every query on it.
	view, err := eng.ScalarString("SELECT sql FROM duckdb_views() WHERE view_name = 'src'")
	if err != nil || !strings.Contains(view, "auto_detect") {
		t.Errorf("the view detects the format again: %s, error %v", view, err)
	}
}

// DuckDB reads a CSV file through a buffer of about 30 MB. If each source kept one
// until the transform ended, a transform over 100 small files would need 5 GB.
func TestCSV_ManySmallSourcesNeedLittleMemory(t *testing.T) {
	eng, err := engine.New()
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()
	if err := eng.Exec("SET memory_limit = '300MB'"); err != nil {
		t.Fatal(err)
	}
	var reads, want []string
	for i := range 20 {
		name := fmt.Sprintf("s%d", i)
		path := filepath.Join(t.TempDir(), name+".csv")
		if err := os.WriteFile(path, fmt.Appendf(nil, "id,v\n%d,a\n%d,b\n", i, i+100), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := source.Register(eng, config.Source{Name: name, Type: "csv", Path: path}); err != nil {
			t.Fatal(err)
		}
		reads = append(reads, "SELECT id, v FROM "+name)
		want = append(want, fmt.Sprintf("%da %db", i, i+100))
	}
	if err := eng.Materialize("result", strings.Join(reads, " UNION ALL ")); err != nil {
		t.Fatal(err)
	}
	got, err := eng.ScalarString("SELECT string_agg(id || v, ' ') FROM result")
	if err != nil {
		t.Fatal(err)
	}
	if got != strings.Join(want, " ") {
		t.Errorf("got %s, want %s", got, strings.Join(want, " "))
	}
}

// DuckDB tries each escape character unless it is told which one to use. It is told
// only if the file has nothing to escape.
func TestCSV_EscapeIsDetectedOnlyIfUsed(t *testing.T) {
	for content, c := range map[string]struct {
		want     string
		detected bool
	}{
		"a,b\n1,it's\n":                                              {"a,b: 1,it's", false},
		"a,b\n1,\"x\"\"y\"\n":                                        {`a,b: 1,x"y`, true},
		"a,b\n1,\"x\\\"y\"\n2,z\n":                                   {`a,b: 1,x"y / 2,z`, true},
		"a,b\n1,\"x'\"y\"\n2,z\n":                                    {`a,b: 1,x"y / 2,z`, true},
		"a|b,c,d\n1|2,\"x\" \"y\",5\n3|4,p,6\n":                      {"a|b,c,d: 1|2,x y,5 / 3|4,p,6", true},
		"id,name,height\n1,\"Smith\" \"Jr\",5\n2,Jones,6\n3,Lee,7\n": {"id,name,height: 1,Smith Jr,5 / 2,Jones,6 / 3,Lee,7", true},
	} {
		t.Run(c.want, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "in.csv")
			if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
				t.Fatal(err)
			}
			if got, err := readPath(t, "csv", path, nil); err != nil || got != c.want {
				t.Errorf("got %q, error %v, want %q", got, err, c.want)
			}
			eng, err := engine.New()
			if err != nil {
				t.Fatal(err)
			}
			defer eng.Close()
			if err := eng.Exec("CALL enable_logging('QueryLog')"); err != nil {
				t.Fatal(err)
			}
			if err := source.Register(eng, config.Source{Name: "src", Type: "csv", Path: path}); err != nil {
				t.Fatal(err)
			}
			n, err := eng.ScalarInt64("SELECT count(*) FROM duckdb_logs WHERE type = 'QueryLog' AND contains(message, 'FROM sniff_csv(') AND contains(message, 'in.csv') AND NOT contains(message, 'escape = ')")
			if err != nil || (n > 0) != c.detected {
				t.Errorf("%d statements detect the escape character, error %v, want any: %v", n, err, c.detected)
			}
		})
	}
}

func TestWatch(t *testing.T) {
	const start = "a,b\n1,2\n"
	for name, c := range map[string]struct {
		now     string
		changed bool
	}{
		"the same":         {start, false},
		"rows added":       {start + "3,4\n", false},
		"columns swapped":  {"b,a\n2,1\n", true},
		"a column renamed": {"a,c\n1,2\n", true},
		"a column added":   {"a,b,c\n1,2,3\n", true},
		"CRLF":             {"a,b\r\n1,2\r\n", true},
		"emptied":          {"", true},
	} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "in.csv")
			if err := os.WriteFile(path, []byte(start), 0o644); err != nil {
				t.Fatal(err)
			}
			check := source.Watch(config.Source{Name: "src", Type: "csv", Path: path})
			if err := os.WriteFile(path, []byte(c.now), 0o644); err != nil {
				t.Fatal(err)
			}
			if err := check(); (err != nil) != c.changed || err != nil && !strings.HasPrefix(err.Error(), `source "src": `+path) {
				t.Errorf("error = %v, want one that names the source and the file: %v", err, c.changed)
			}
		})
	}
}

// Detecting the types in a whole file is slow. A scan that finds only plain values
// after the start of the file replaces it; any other value brings it back.
func TestCSV_WholeFileIsDetectedOnlyIfNeeded(t *testing.T) {
	const row = "1,1.5,2024-01-01,2024-01-01 10:00:00,true,x,\n"
	for name, c := range map[string]struct {
		late  string
		types string
		scans int64
	}{
		"plain":           {"-20,-0.25,1999-12-31,1999-12-31 23:59:59,false,007,\n", "BIGINT,DOUBLE,DATE,TIMESTAMP,BOOLEAN,VARCHAR,VARCHAR", 0},
		"empty":           {",,,,,,\n", "BIGINT,DOUBLE,DATE,TIMESTAMP,BOOLEAN,VARCHAR,VARCHAR", 0},
		"leading zeros":   {"007,1.5,2024-01-01,2024-01-01 10:00:00,true,x,\n", "VARCHAR,DOUBLE,DATE,TIMESTAMP,BOOLEAN,VARCHAR,VARCHAR", 1},
		"decimal zeros":   {"1,007.5,2024-01-01,2024-01-01 10:00:00,true,x,\n", "BIGINT,VARCHAR,DATE,TIMESTAMP,BOOLEAN,VARCHAR,VARCHAR", 1},
		"time in a date":  {"1,1.5,2024-01-01 10:00:00,2024-01-01 10:00:00,true,x,\n", "BIGINT,DOUBLE,TIMESTAMP,TIMESTAMP,BOOLEAN,VARCHAR,VARCHAR", 1},
		"time zone":       {"1,1.5,2024-01-01,2024-01-01 10:00:00+05,true,x,\n", "BIGINT,DOUBLE,DATE,VARCHAR,BOOLEAN,VARCHAR,VARCHAR", 1},
		"number for true": {"1,1.5,2024-01-01,2024-01-01 10:00:00,2,x,\n", "BIGINT,DOUBLE,DATE,TIMESTAMP,VARCHAR,VARCHAR,VARCHAR", 1},
		"empty no more":   {"1,1.5,2024-01-01,2024-01-01 10:00:00,true,x,5\n", "BIGINT,DOUBLE,DATE,TIMESTAMP,BOOLEAN,VARCHAR,BIGINT", 1},
	} {
		t.Run(name, func(t *testing.T) {
			eng, err := engine.New()
			if err != nil {
				t.Fatal(err)
			}
			defer eng.Close()
			if err := eng.Exec("CALL enable_logging('QueryLog')"); err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(t.TempDir(), "in.csv")
			if err := os.WriteFile(path, []byte("i,n,d,t,b,s,e\n"+strings.Repeat(row, 30_000)+c.late), 0o644); err != nil {
				t.Fatal(err)
			}
			if err := source.Register(eng, config.Source{Name: "src", Type: "csv", Path: path}); err != nil {
				t.Fatal(err)
			}
			if types, err := eng.ScalarString("SELECT string_agg(column_type, ',') FROM (DESCRIBE src)"); err != nil || types != c.types {
				t.Errorf("types %s, error %v, want %s", types, err, c.types)
			}
			n, err := eng.ScalarInt64("SELECT count(*) FROM duckdb_logs WHERE type = 'QueryLog' AND contains(message, 'in.csv') AND contains(message, 'sample_size = -1')")
			if err != nil || n != c.scans {
				t.Errorf("DuckDB detected the types in the whole file %d times, error %v, want %d", n, err, c.scans)
			}
			// The plain scan has shown that plain timestamps have no zone.
			zones := int64(0)
			if name == "time zone" || name == "time in a date" {
				zones = 1
			}
			n, err = eng.ScalarInt64("SELECT count(*) FROM duckdb_logs WHERE type = 'QueryLog' AND contains(message, 'in.csv') AND contains(message, 'A-Za-z/_')")
			if err != nil || n != zones {
				t.Errorf("%d statements look for time zones, error %v, want %d", n, err, zones)
			}
		})
	}
}

// A file whose first rows are not plain is not scanned in full to find that out.
func TestCSV_PlainScanStopsAtTheStart(t *testing.T) {
	for early, want := range map[string]int64{"x,1.5\n": 1, "x,1e5\n": 0} {
		eng, err := engine.New()
		if err != nil {
			t.Fatal(err)
		}
		defer eng.Close()
		if err := eng.Exec("CALL enable_logging('QueryLog')"); err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(t.TempDir(), "in.csv")
		if err := os.WriteFile(path, []byte("a,b\n"+early+strings.Repeat("x,1.5\n", 3000)), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := source.Register(eng, config.Source{Name: "src", Type: "csv", Path: path}); err != nil {
			t.Fatal(err)
		}
		n, err := eng.ScalarInt64("SELECT count(*) FROM duckdb_logs WHERE type = 'QueryLog' AND contains(message, 'in.csv') AND contains(message, 'bool_and') AND NOT contains(message, 'LIMIT 2000')")
		if err != nil || n != want {
			t.Errorf("%q: %d plain scans, error %v, want %d", early, n, err, want)
		}
	}
}

// A shorter file is detected only once, so that has to cover all of its rows. DuckDB
// reads 20,480 rows for it, so a file that is a little longer needs more.
func TestCSV_LateValueNearTheEndOfTheSample(t *testing.T) {
	for _, early := range []int{15_000, 20_500} {
		got, err := readFile(t, "csv", "in.csv", "a,b\n"+strings.Repeat("1,x\n", early)+"1.5,x\n", nil)
		if err != nil {
			t.Fatal(err)
		}
		if values := strings.Split(got, " / "); len(values) != early+1 || values[early] != "1.5,x" {
			t.Errorf("%d rows, the last is %q, want %d and %q", len(values), values[len(values)-1], early+1, "1.5,x")
		}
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
