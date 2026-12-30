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
			if err := check(); (err != nil) != c.changed {
				t.Errorf("error = %v, want one: %v", err, c.changed)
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

// A file this long is detected only once, so that has to cover all of its rows.
func TestCSV_LateValueWithinTheSample(t *testing.T) {
	const early = 15_000
	got, err := readFile(t, "csv", "in.csv", "a,b\n"+strings.Repeat("1,x\n", early)+"1.5,x\n", nil)
	if err != nil {
		t.Fatal(err)
	}
	if values := strings.Split(got, " / "); len(values) != early+1 || values[early] != "1.5,x" {
		t.Errorf("%d rows, the last is %q, want %d and %q", len(values), values[len(values)-1], early+1, "1.5,x")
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
