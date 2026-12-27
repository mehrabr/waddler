package engine_test

import (
	"os"
	"regexp"
	"strings"
	"testing"

	"github.com/mehrabr/waddler/internal/engine"
)

// materialize runs query as a transform would run and returns the rows of its
// first column, joined by commas.
func materialize(t *testing.T, query string) (string, error) {
	t.Helper()
	eng, err := engine.New()
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()
	if err := eng.Materialize("result", query); err != nil {
		return "", err
	}
	got, err := eng.ScalarString("SELECT string_agg(v::VARCHAR, ',') FROM result AS r(v)")
	if err != nil {
		t.Fatal(err)
	}
	return got, nil
}

func TestMaterialize_TrailingSemicolon(t *testing.T) {
	for _, tc := range []struct{ query, want string }{
		{"SELECT 7", "7"},
		{"SELECT 7;", "7"},
		{"SELECT 7 ; ;\n\n", "7"},
		{"SELECT 7; -- it's done; really", "7"},
		{"SELECT 7; /* a; /* b; */ c */ -- d\n", "7"},
		{"SELECT 7 -- no semicolon", "7"},
		{"SELECT 7 -- a; b\n + 1;", "8"},
		{"SELECT 7 /* a; */;\u00a0", "7"},
		{"SELECT 7 - -1;", "8"},
		{"SELECT '; --'", "; --"},
		{"SELECT 'it''s; --';", "it's; --"},
		{`SELECT E'\'; --';`, "'; --"},
		{`SELECT 7 AS "; --";`, "7"},
		{"SELECT $$; --$$;", "; --"},
		{"SELECT $a$; $$ --$a$;", "; $$ --"},
		{"SELECT a$b$c FROM (SELECT 7 AS a$b$c); -- $b$", "7"},
		{"SELECT * FROM (VALUES (2), (1)) ORDER BY 1;", "1,2"},
	} {
		if got, err := materialize(t, tc.query); err != nil || got != tc.want {
			t.Errorf("%q: got %q, error %v, want %q", tc.query, got, err, tc.want)
		}
	}
}

func TestMaterialize_TwoStatementsFail(t *testing.T) {
	for _, query := range []string{
		"SELECT 1; SELECT 2",
		"SELECT 1; SELECT 2;",
		"SELECT 1; -- one\nSELECT 2; -- two",
		"SELECT 1; /* one */ SELECT 2 /* two */",
		"SELECT 1; /* /* */ -- */ SELECT 2",
		"SELECT 1 AS a; */ SELECT 2 AS b /*",
		";",
	} {
		if got, err := materialize(t, query); err == nil || !strings.Contains(err.Error(), "syntax error") {
			t.Errorf("%q: got %q, error %v, want a syntax error", query, got, err)
		}
	}
}

func TestRequireDuckDB_NamesTheDriverInGoMod(t *testing.T) {
	mod, err := os.ReadFile("../../go.mod")
	if err != nil {
		t.Fatal(err)
	}
	driver := regexp.MustCompile(`(?m)^\s*(\S+/duckdb-go/v\d+) `).FindSubmatch(mod)
	if driver == nil {
		t.Fatal("no DuckDB driver in go.mod")
	}
	eng, err := engine.New()
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()
	if err := eng.RequireDuckDB(1, 5, 3); err != nil {
		t.Errorf("the bundled DuckDB is rejected: %v", err)
	}
	want := "go get " + string(driver[1]) + "@latest"
	if err := eng.RequireDuckDB(99, 0, 0); err == nil || !strings.Contains(err.Error(), want) {
		t.Errorf("error = %v, want one that contains %q", err, want)
	}
}
