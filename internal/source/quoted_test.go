package source

import (
	"bytes"
	"compress/gzip"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/mehrabr/waddler/internal/config"
	"github.com/mehrabr/waddler/internal/engine"
	"github.com/mehrabr/waddler/internal/sqlutil"
)

// DuckDB splits a file of over 8 MB between threads. A thread can then start at a
// line inside quotes that looks like a row.
func TestCSV_LineBreaksInQuotes(t *testing.T) {
	const rows = 400_000
	for name, c := range map[string]struct{ value, sql string }{ // sql builds value from the row number, n
		"address": {"%d Main St, Springfield\nIL 62701, USA", `n || E' Main St, Springfield\nIL 62701, USA'`},
		"rows":    {"%d,one\n1,two\n2,three\n3,four", `n || E',one\n1,two\n2,three\n3,four'`},
	} {
		t.Run(name, func(t *testing.T) {
			var content strings.Builder
			content.WriteString("id,note\n")
			for i := range rows {
				fmt.Fprintf(&content, "%d,\""+c.value+"\"\n", i, i)
			}
			path := filepath.Join(t.TempDir(), "in.csv")
			if err := os.WriteFile(path, []byte(content.String()), 0o644); err != nil {
				t.Fatal(err)
			}
			eng, err := engine.New()
			if err != nil {
				t.Fatal(err)
			}
			defer eng.Close()
			if err := eng.Exec("SET threads = 2"); err != nil { // the same on every machine
				t.Fatal(err)
			}
			if err := Register(eng, config.Source{Name: "src", Type: "csv", Path: path}); err != nil {
				t.Fatal(err)
			}
			for query, want := range map[string]int64{
				"SELECT count(*) FROM src": rows,
				"SELECT count(*) FROM (SELECT *, row_number() OVER () - 1 AS n FROM src) WHERE id = n AND note = " + c.sql:                         rows,
				"SELECT count(*) FROM (SELECT note, row_number() OVER () - 1 AS n FROM (SELECT note FROM src LIMIT 350000)) WHERE note = " + c.sql: 350_000,
			} {
				if got, err := eng.ScalarInt64(query); err != nil || got != want {
					t.Errorf("%s: got %d, error %v, want %d", query, got, err, want)
				}
			}
		})
	}
}

func TestQuotedLineBreak(t *testing.T) {
	for text, want := range map[string]bool{
		"":                                 false,
		"a,b\n1,x\n":                       false,
		"a,b\r\n\"1\",\"x, y\"\r\n":        false,
		"a,b\n1,\"say \"\"hi\"\"\"\n2,z\n": false,
		"a,b\n1,5\" pipe\n2,z\n":           false,
		"a,b\n1,\"5\"\n2,z\n":              false,
		"a,b\n1,\"x\ny\"\n":                true,
		"a,b\r\n1,\"x\r\ny\"\r\n":          true,
		"a,b\r\n1,\"x\ny\"\r\n":            true,
		"a,b\r1,\"x\ry\"\r":                true,
		"\"a\nb\",c\n1,2\n":                true,
		"a,b\n1,\"\"\"x\"\"\ny\"\n":        true,
		"a,b\n1,5\" pipe,\"x\ny\"\n":       true,
	} {
		for size := 6; size <= len(text)+6; size++ { // however the reads split it; the first holds a line break
			var scan quoteScan
			got := false
			for rest := text; rest != ""; {
				n := min(size, len(rest))
				got = got || scan.lineBreak([]byte(rest[:n]))
				rest = rest[n:]
			}
			if got != want {
				t.Errorf("%q in parts of %d: got %v, want %v", text, size, got, want)
			}
		}
	}
}

// oneThread reports whether the view src reads its file on one thread.
func oneThread(t *testing.T, eng *engine.Engine) bool {
	t.Helper()
	view, err := eng.ScalarString("SELECT sql FROM duckdb_views() WHERE view_name = 'src'")
	if err != nil {
		t.Fatal(err)
	}
	return strings.Contains(view, "parallel")
}

func TestCSV_OneThreadOnlyIfNeeded(t *testing.T) {
	broken := strings.Repeat("1,\"x\ny\"\n", 1_000_000)
	header := "a,b\n"
	above := header + broken[:len("1,\"x\ny\"\n")*(int(csvSplit)/len("1,\"x\ny\"\n")+1)]
	below := header + broken[:len("1,\"x\ny\"\n")*(int(csvSplit)/len("1,\"x\ny\"\n")-1)]
	for name, c := range map[string]struct {
		content string
		want    bool
	}{
		"above the size":    {above, true},
		"below the size":    {below, false},
		"no line break":     {strings.ReplaceAll(above, "x\ny", "x, y"), false},
		"backslash escapes": {strings.Replace(above, "x\ny", "x\\\"\ny", 1), false},
	} {
		for ext, pack := range map[string]func(string) string{"": nil, ".gz": gzipped} {
			t.Run(name+ext, func(t *testing.T) {
				content := c.content
				if pack != nil {
					content = pack(content)
				}
				eng, err := registerText(t, "in.csv"+ext, content, nil)
				if err != nil {
					t.Fatal(err)
				}
				if got := oneThread(t, eng); got != c.want {
					t.Errorf("one thread: %v, want %v", got, c.want)
				}
			})
		}
	}
}

func gzipped(content string) string {
	var out bytes.Buffer
	w := gzip.NewWriter(&out)
	w.Write([]byte(content)) // a buffer takes every write
	w.Close()
	return out.String()
}

// On one thread DuckDB leaves out the rest of the file after a quote that does not
// close, without an error. waddler must report it, and must not refuse a valid file.
func TestCSV_LineBreaksInQuotesThenCutOff(t *testing.T) {
	splitAll(t)
	const rows = 25_000 // more than the sniffer reads
	const notClosed = "a quote in row 25001 does not close"
	skip := map[string]string{"skip": "1"}
	for name, c := range map[string]struct {
		above, end string
		options    map[string]string
		want       string // "" if the file is valid
	}{
		"valid":              {"", "", nil, ""},
		"in quotes":          {"", "1,\"x", nil, notClosed},
		"after a line break": {"", "1,\"x\n", nil, notClosed},
		"rows inside":        {"", "1,\"x\n2,z\n3,z\n", nil, notClosed},
		"text after a quote": {"", "1,\"x\"y,\"\n", nil, notClosed},
		"skip, valid":        {"it's a \"title\n", "", skip, ""},
		"skip, cut":          {"it's a \"title\n", "1,\"x", skip, notClosed},
		"blank line, valid":  {"\n", "", nil, ""},
		"blank line, cut":    {"\n", "1,\"x", nil, notClosed},
		// With a backslash as the escape, all threads are kept: they report the cut.
		"backslash, valid": {"", "1,C:\\\n2,z\n", nil, ""},
		"backslash, cut":   {"", "1,C:\\\n\"x", nil, "Value with unterminated quote"},
	} {
		for _, newLine := range []string{"\n", "\r"} {
			t.Run(fmt.Sprintf("%s, %q", name, newLine), func(t *testing.T) {
				header := "a,b\n"
				if strings.HasPrefix(name, "backslash") {
					header = "a,\"b\\\"\"\n"
				}
				content := strings.ReplaceAll(c.above+header+strings.Repeat("1,\"x\ny\"\n", rows)+c.end, "\n", newLine)
				eng, err := registerText(t, "in.csv", content, c.options)
				if c.want != "" {
					if err == nil || !strings.Contains(err.Error(), c.want) {
						t.Errorf("error %v, want %q", err, c.want)
					}
					return
				}
				if err != nil {
					t.Fatal(err)
				}
				value := sqlutil.QuoteLiteral("x" + newLine + "y")
				if n, err := eng.ScalarInt64("SELECT count(*) FROM src AS r(a, b) WHERE a = 1 AND b = " + value); err != nil || n != rows {
					t.Errorf("%d rows, error %v, want %d", n, err, rows)
				}
			})
		}
	}
}

// The start has one column, so waddler looks for a delimiter in the rest.
func TestCSV_OneColumnThenQuoteThatDoesNotClose(t *testing.T) {
	splitAll(t)
	_, err := registerText(t, "in.csv", "name\n"+strings.Repeat("ann\n", 25_000)+"3,\"cut\n"+strings.Repeat("4,z\n", 5000), nil)
	if err == nil || !strings.Contains(err.Error(), `line 25002 has ","`) {
		t.Errorf("error %v, want the delimiter on line 25002", err)
	}
}

// splitAll makes waddler treat small files as files that DuckDB splits.
func splitAll(t *testing.T) {
	size := csvSplit
	csvSplit = 0
	t.Cleanup(func() { csvSplit = size })
}

func registerText(t *testing.T, name, content string, options map[string]string) (*engine.Engine, error) {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	eng, err := engine.New()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { eng.Close() })
	return eng, Register(eng, config.Source{Name: "src", Type: "csv", Path: path, Options: options})
}
