package engine_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mehrabr/waddler/internal/engine"
)

// engineWithTable has a table t(a, b) with the rows (1, 2) and (2, 3).
func engineWithTable(t *testing.T) *engine.Engine {
	t.Helper()
	eng, err := engine.New()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = eng.Close() })
	if err := eng.Materialize("t", "SELECT * FROM (VALUES (1, 2), (2, 3)) AS v(a, b)"); err != nil {
		t.Fatal(err)
	}
	return eng
}

func TestOneReadingStatementRuns(t *testing.T) {
	for _, tc := range []struct {
		query string
		want  int64
	}{
		{"SELECT count(*) FROM t", 2},
		{"(SELECT 7)", 7},
		{"SELECT 7; ; -- it's done; really\n/* a; /* b; */ */", 7},
		{"SELECT 7 -- a; b", 7},
		{"SELECT length('; COPY t TO ') -- ;\n;", 12},
		{"WITH x AS (SELECT 7 AS n) SELECT n FROM x", 7},
		{"WITH RECURSIVE x(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM x WHERE n < 7) SELECT max(n) FROM x", 7},
		{"FROM t SELECT max(a);", 2},
		{"VALUES (7)", 7},
		{"SELECT 7 UNION SELECT 7 ORDER BY 1 LIMIT 1", 7},
		{"SELECT sum(a) FROM t", 3},
		{"SELECT count(*) FROM (DESCRIBE t)", 2},
		{"SELECT count(*) FROM (SUMMARIZE t)", 2},
		// DuckDB turns these into several statements.
		{"PIVOT (SELECT 1 AS a, 7 AS b) ON a USING sum(b)", 7},
		{"SELECT count(*) FROM (PIVOT t ON a USING sum(b) GROUP BY b);", 2},
		{"WITH p AS (PIVOT t ON a USING sum(b)) SELECT \"1\" + length('; )') FROM p; -- ;", 5},
	} {
		eng := engineWithTable(t)
		if got, err := eng.Check("; \n;" + tc.query); err != nil || got != tc.want {
			t.Errorf("check with semicolons first %q: got %d, error %v, want %d", tc.query, got, err, tc.want)
		}
		eng = engineWithTable(t)
		if got, err := eng.Check(tc.query); err != nil || got != tc.want {
			t.Errorf("check %q: got %d, error %v, want %d", tc.query, got, err, tc.want)
		}
		eng = engineWithTable(t)
		if err := eng.Materialize("result", tc.query); err != nil {
			t.Errorf("transform %q: %v", tc.query, err)
		} else if got, err := eng.ScalarInt64("SELECT * FROM result"); err != nil || got != tc.want {
			t.Errorf("transform %q: got %d, error %v, want %d", tc.query, got, err, tc.want)
		}
	}
	for _, query := range []string{"DESCRIBE t", "SUMMARIZE t;", "SHOW TABLES", "TABLE t", "UNPIVOT t ON a, b",
		"PIVOT t ON a USING sum(b);", "(VALUES (1)) AS x JOIN (VALUES (2)) AS y ON true"} {
		if err := engineWithTable(t).Materialize("result", query); err != nil {
			t.Errorf("transform %q: %v", query, err)
		}
	}
}

// Each query would write a file or change the table t.
func TestOtherStatementsDoNotRun(t *testing.T) {
	dir := t.TempDir()
	copyTo := "COPY (SELECT 1) TO '" + filepath.Join(dir, "pwned.csv") + "'"
	queries := []string{
		copyTo + "; SELECT 1",
		"SELECT 1; " + copyTo,
		"SELECT 1) AS a; " + copyTo + "; SELECT * FROM (SELECT 1",
		"SELECT 1) AS a; " + copyTo + "; SELECT 1 --",
		"SELECT 1) AS a; " + copyTo + "; SELECT 1 /*",
		"PIVOT t ON a USING sum(b)) AS a; " + copyTo + "; SELECT * FROM (SELECT 1",
		"PIVOT t ON a USING sum(b); " + copyTo,
		// trimSemicolon reads these otherwise than DuckDB.
		"SELECT 1 AS €$$; " + copyTo + "; SELECT 1 AS €$$",
		"SELECT E'a'\n'\\' '; " + copyTo + "; SELECT ''",
	}
	for _, query := range append(queries, "INSERT INTO t VALUES (3, 4) RETURNING a", "DELETE FROM t RETURNING a",
		"SET threads = 1; SELECT 1", "ATTACH ':memory:' AS other; SELECT 1", "CALL force_checkpoint()",
		"EXPLAIN ANALYZE SELECT 1", "PRAGMA database_list", copyTo, "", ";") {
		eng := engineWithTable(t)
		if n, err := eng.Check(query); err == nil {
			t.Errorf("check %q: got %d, want an error", query, n)
		}
		if err := eng.Materialize("result", query); err == nil {
			t.Errorf("transform %q: want an error", query)
		}
		if n, err := eng.ScalarInt64("SELECT count(*) FROM t"); err != nil || n != 2 {
			t.Errorf("%q: t has %d rows, error %v, want 2", query, n, err)
		}
		if n, err := eng.ScalarInt64("SELECT count(*) FROM duckdb_databases() WHERE NOT internal"); err != nil || n != 1 {
			t.Errorf("%q: %d databases, error %v, want 1", query, n, err)
		}
	}
	if files, err := os.ReadDir(dir); err != nil || len(files) > 0 {
		t.Errorf("wrote %v, error %v", files, err)
	}
}

// A SELECT can turn on DuckDB's other parser, which accepts other SQL.
func TestCheck_OtherParser(t *testing.T) {
	const other = "SELECT count(*) FROM enable_peg_parser()"
	for name, turnOn := range map[string]func(*engine.Engine) error{
		"transform": func(eng *engine.Engine) error { return eng.Materialize("result", other) },
		"check":     func(eng *engine.Engine) error { _, err := eng.Check(other); return err },
	} {
		for _, query := range []string{"TRUNCATE t", "TRUNCATE TABLE t", "DELETE FROM t", "SELECT 1; TRUNCATE t",
			"SELECT 1) SELECT 1; TRUNCATE t; WITH x AS (SELECT 1"} {
			eng := engineWithTable(t)
			if err := turnOn(eng); err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			if n, err := eng.Check(query); err == nil {
				t.Errorf("%s, then check %q: got %d, want an error", name, query, n)
			}
			if n, err := eng.Check("SELECT count(*) FROM t"); err != nil || n != 2 {
				t.Errorf("%s, then check %q: t has %d rows, error %v, want 2", name, query, n, err)
			}
		}
	}
}

// None of the comments closes. Looking for the end of each one took 8 seconds.
func TestCheck_ManyOpenComments(t *testing.T) {
	start := time.Now()
	if _, err := engineWithTable(t).Check("SELECT 1 " + strings.Repeat("/* ", 50_000)); err == nil {
		t.Error("want an error")
	}
	if took := time.Since(start); took > 3*time.Second {
		t.Errorf("took %v", took)
	}
}

// The error quotes the user's SQL, and nothing that waddler added to it.
func TestCheck_SyntaxError(t *testing.T) {
	_, err := engineWithTable(t).Check("SELECT (1")
	if err == nil || !strings.Contains(err.Error(), "syntax error at end of input") {
		t.Errorf("got %v", err)
	}
}

// Looking at the SQL first must not read a source one more time.
func TestCheckDoesNotReadMore(t *testing.T) {
	path := filepath.Join(t.TempDir(), "in.json")
	if err := os.WriteFile(path, []byte(`[{"a": 1}, {"a": 2}]`), 0o600); err != nil {
		t.Fatal(err)
	}
	opens := func(run func(eng *engine.Engine) error) int64 {
		eng := engineWithTable(t)
		if err := eng.CreateView("s", "SELECT * FROM read_json_auto('"+path+"')"); err != nil {
			t.Fatal(err)
		}
		if err := eng.Exec("CALL enable_logging('FileSystem')"); err != nil {
			t.Fatal(err)
		}
		if err := run(eng); err != nil {
			t.Fatal(err)
		}
		n, err := eng.ScalarInt64("SELECT count(*) FROM duckdb_logs WHERE contains(message, 'in.json') AND contains(message, 'OPEN')")
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	const query = "SELECT count(*) FROM s"
	plain := opens(func(eng *engine.Engine) error { _, err := eng.ScalarInt64(query); return err })
	check := opens(func(eng *engine.Engine) error { _, err := eng.Check(query); return err })
	if plain == 0 || check != plain {
		t.Errorf("the check opened the file %d times, and the query alone %d times", check, plain)
	}
	const text = "SELECT *, 'a%b' AS x FROM s"
	plain = opens(func(eng *engine.Engine) error { return eng.Materialize("r", strings.ReplaceAll(text, "%", ",")) })
	semicolon := opens(func(eng *engine.Engine) error { return eng.Materialize("r", strings.ReplaceAll(text, "%", ";")) })
	if plain == 0 || semicolon != plain {
		t.Errorf("a transform with a semicolon opened the file %d times, and without it %d times", semicolon, plain)
	}
}
