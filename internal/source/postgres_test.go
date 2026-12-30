package source_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mehrabr/waddler/internal/config"
	"github.com/mehrabr/waddler/internal/engine"
	"github.com/mehrabr/waddler/internal/runner"
	"github.com/mehrabr/waddler/internal/source"
)

const postgresDSNVar = "WADDLER_TEST_POSTGRES_DSN"

func newEngine(t *testing.T) *engine.Engine {
	t.Helper()
	eng, err := engine.New()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = eng.Close() })
	return eng
}

// assertNoSecret checks err and everything errors.Unwrap can reach from it.
func assertNoSecret(t *testing.T, err error, secrets ...string) {
	t.Helper()
	var walk func(error)
	walk = func(e error) {
		if e == nil {
			return
		}
		for _, text := range []string{e.Error(), fmt.Sprintf("%+v", e), fmt.Sprintf("%#v", e)} {
			for _, s := range secrets {
				if strings.Contains(text, s) {
					t.Errorf("error of type %T contains %q:\n%s", e, s, text)
				}
			}
		}
		switch u := e.(type) {
		case interface{ Unwrap() []error }:
			for _, inner := range u.Unwrap() {
				walk(inner)
			}
		default:
			walk(errors.Unwrap(e))
		}
	}
	walk(err)
}

// assertCatalogHasNoSecret checks what a transform can read from DuckDB's catalog.
func assertCatalogHasNoSecret(t *testing.T, eng *engine.Engine, secrets ...string) {
	t.Helper()
	for _, from := range []string{"duckdb_views()", "duckdb_databases()", "duckdb_secrets()"} {
		text, err := eng.ScalarString("SELECT coalesce(string_agg(CAST(t AS VARCHAR), chr(10)), '') FROM " + from + " t")
		if err != nil {
			t.Fatal(err)
		}
		for _, s := range secrets {
			if strings.Contains(text, s) {
				t.Errorf("%s contains %q:\n%s", from, s, text)
			}
		}
	}
}

// Port 1 on 127.0.0.1 refuses connections, so these tests need no server.
func TestPostgres_FailedConnectionHidesPassword(t *testing.T) {
	const refused = "Connection refused"
	tests := []struct {
		name    string
		dsn     string
		secrets []string // whole password, its encoded form, and its pieces
		want    string
	}{
		{"keyword", `host=127.0.0.1 port=1 user=w password=SEKRET123 dbname=postgres`,
			[]string{"SEKRET"}, refused},
		{"keyword password first", `password=SEKRET123 host=127.0.0.1 port=1 user=w`,
			[]string{"SEKRET"}, refused},
		{"keyword spaces around equals", `host=127.0.0.1 port=1 user=w password = SEKRET123`,
			[]string{"SEKRET"}, refused},
		{"keyword quoted with space", `host=127.0.0.1 port=1 user=w password='SEK RET'`,
			[]string{"SEK", "RET"}, refused},
		{"keyword escaped quote and backslash", `host=127.0.0.1 port=1 user=w password='SEK\'RE\\T'`,
			[]string{"SEK", `RE\`}, refused},
		{"keyword double quote", `host=127.0.0.1 port=1 user=w password=SEK"RET`,
			[]string{"SEK", "RET"}, refused},
		{"keyword unquoted space", `host=127.0.0.1 port=1 user=w password=SEK RET dbname=postgres`,
			[]string{"SEK", "RET"}, "dsn is not valid"},
		{"keyword unterminated quote", `host=127.0.0.1 port=1 user=w password='SEK RET`,
			[]string{"SEK", "RET"}, "dsn is not valid"},
		{"keyword ssl key password", `host=127.0.0.1 port=1 user=w sslpassword=SEKRET123`,
			[]string{"SEKRET"}, refused},
		{"uri", `postgresql://w:SEKRET123@127.0.0.1:1/postgres`,
			[]string{"SEKRET"}, refused},
		{"uri short scheme", `postgres://w:SEKRET123@127.0.0.1:1/postgres`,
			[]string{"SEKRET"}, refused},
		{"uri percent-encoded", `postgresql://w:SEK%20RET%27%40x@127.0.0.1:1/postgres`,
			[]string{"SEK", "RET", "%20", "%27"}, refused},
		{"uri bad percent-encoding", `postgresql://w:SEK%zzRET@127.0.0.1:1/postgres`,
			[]string{"SEK", "RET", "%zz"}, "dsn is not valid"},
		{"uri unescaped slash", `postgresql://w:SEK/RET@127.0.0.1:1/postgres`,
			[]string{"SEK", "RET"}, "dsn is not valid"},
		{"uri unescaped at sign", `postgresql://w:SEK@RET@127.0.0.1:1/postgres`,
			[]string{"SEK", "RET"}, "dsn is not valid"},
		{"uri query parameter", `postgresql://127.0.0.1:1/postgres?user=w&password=SEKRET123`,
			[]string{"SEKRET"}, refused},
		{"uri query parameter encoded", `postgresql://127.0.0.1:1/postgres?password=SEK%20RET&user=w`,
			[]string{"SEK", "RET", "%20"}, refused},
		{"uri query parameter extra equals", `postgresql://127.0.0.1:1/postgres?user=w&password=SEK=RET`,
			[]string{"SEK", "RET"}, "dsn is not valid"},
		{"password only", `SEKRET123`,
			[]string{"SEKRET"}, "dsn is not valid"},
		{"uri unescaped at sign and comma", `postgresql://w:SEK@RET,x@127.0.0.1:1/postgres`,
			[]string{"SEK", "RET"}, "percent-encode"},
		{"uri unescaped at sign and encoded comma", `postgresql://w:SEK@RET%2Cx@127.0.0.1:1/postgres`,
			[]string{"SEK", "RET"}, "percent-encode"},
		{"uri unescaped at sign and brackets", `postgresql://w:SEK@[RET]/x@127.0.0.1:1/postgres`,
			[]string{"SEK", "RET"}, "percent-encode"},
		{"uri unescaped at sign and question mark", `postgresql://w:SEK@RET?x@127.0.0.1:1/postgres`,
			[]string{"SEK", "RET"}, "percent-encode"},
		{"uri encoded zero byte", `postgresql://w:SEK%00RET@127.0.0.1:1/postgres`,
			[]string{"SEK", "RET"}, "dsn is not valid"},
		{"uri query unescaped ampersand", `postgresql://127.0.0.1:1/postgres?password=SEK&RET=x`,
			[]string{"SEK", "RET"}, "option Postgres does not know"},
		{"uri query ssl key password", `postgresql://w@127.0.0.1:1/postgres?sslpassword=SEKRET123`,
			[]string{"SEKRET"}, refused},
		{"keyword unquoted space and equals", `host=127.0.0.1 port=1 user=w password=SEK RET=x`,
			[]string{"SEK", "RET"}, "option Postgres does not know"},
		{"oauth client secret", `host=127.0.0.1 port=1 user=w oauth_client_secret=SEKRET123`,
			[]string{"SEKRET"}, refused},
		{"scram client key", `host=127.0.0.1 port=1 user=w scram_client_key=SEKRET123`,
			[]string{"SEKRET"}, "invalid SCRAM client key"},
		{"scram server key", `postgresql://w@127.0.0.1:1/postgres?scram_server_key=SEKRET123`,
			[]string{"SEKRET"}, "invalid SCRAM server key"},
		{"keyword misspelled", `host=127.0.0.1 port=1 user=w passwd=SEKRET123`,
			[]string{"SEKRET"}, "option Postgres does not know"},
		// The host may be shown; that it is also the password must not be.
		{"password equals host", `host=127.0.0.1 port=1 user=w password=127.0.0.1`,
			[]string{"password="}, refused},
	}
	for _, tt := range tests {
		for _, viaEnv := range []bool{false, true} {
			name, dsn := tt.name+"/inline", tt.dsn
			if viaEnv {
				name, dsn = tt.name+"/from env", "${WADDLER_TEST_LEAK_DSN}"
			}
			t.Run(name, func(t *testing.T) {
				t.Setenv("WADDLER_TEST_LEAK_DSN", tt.dsn)
				eng := newEngine(t)
				err := source.Register(eng, config.Source{
					Name: "crm", Type: "postgres", DSN: dsn, Table: "donors",
				})
				if err == nil {
					t.Fatal("expected a connection error")
				}
				assertNoSecret(t, err, append(tt.secrets, tt.dsn)...)
				// DuckDB does not redact SCRAM keys in duckdb_secrets().
				if tt.name != "password equals host" && !strings.HasPrefix(tt.name, "scram") {
					assertCatalogHasNoSecret(t, eng, tt.secrets...)
				}
				for _, want := range []string{`source "crm"`, "connection failed", tt.want} {
					if !strings.Contains(err.Error(), want) {
						t.Errorf("error does not contain %q:\n%s", want, err)
					}
				}
			})
		}
	}
}

func TestPostgres_FailedConnectionNamesHostAndPort(t *testing.T) {
	err := source.Register(newEngine(t), config.Source{
		Name: "crm", Type: "postgres", Table: "donors",
		DSN: "host=127.0.0.1 port=1 user=w password=SEKRET123",
	})
	if err == nil {
		t.Fatal("expected a connection error")
	}
	for _, want := range []string{"127.0.0.1", "port 1 failed"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error does not contain %q:\n%s", want, err)
		}
	}
}

func TestPostgres_UnsetVariable(t *testing.T) {
	register := func(dsn string) error {
		return source.Register(newEngine(t), config.Source{
			Name: "crm", Type: "postgres", DSN: dsn, Table: "donors",
		})
	}

	// $RET9 inside an inline password reads as an unset variable.
	err := register("host=127.0.0.1 port=1 user=w password=SEK$RET9")
	if err == nil {
		t.Fatal("expected an error for an unset variable")
	}
	assertNoSecret(t, err, "SEK", "RET9")
	if !strings.Contains(err.Error(), `source "crm"`) {
		t.Errorf("error does not name the source: %s", err)
	}

	// A normal ${VAR} reference is still named, so the user can set it.
	err = register("${WADDLER_TEST_NOT_SET}")
	if err == nil || !strings.Contains(err.Error(), "WADDLER_TEST_NOT_SET") {
		t.Errorf("error does not name the missing variable: %v", err)
	}
}

func testDSN(t *testing.T) string {
	t.Helper()
	dsn := os.Getenv(postgresDSNVar)
	if dsn == "" {
		t.Skipf("set %s to a Postgres DSN to run this test", postgresDSNVar)
	}
	return dsn
}

func runPSQL(dsn, sql string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, "psql", "-X", "-q", "-v", "ON_ERROR_STOP=1", "-d", dsn, "-c", sql).CombinedOutput()
	if err != nil {
		return fmt.Errorf("psql: %w\n%s", err, out)
	}
	return nil
}

// newSchema creates a schema that is dropped when the test ends.
func newSchema(t *testing.T, dsn string) string {
	t.Helper()
	if _, err := exec.LookPath("psql"); err != nil {
		t.Skipf("psql is needed to create the test tables: %v", err)
	}
	schema := fmt.Sprintf("waddler_test_%d_%d", os.Getpid(), time.Now().UnixNano())
	if err := runPSQL(dsn, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := runPSQL(dsn, "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Errorf("clean up schema %s: %v", schema, err)
		}
	})
	return schema
}

func TestPostgres_ReadsValues(t *testing.T) {
	dsn := testDSN(t)
	schema := newSchema(t, dsn)
	if err := runPSQL(dsn, fmt.Sprintf(`
		CREATE TABLE %s.readings (
			id integer, big bigint, price numeric(12,2), ratio double precision,
			ts timestamp, ts_tz timestamptz, day date, ok boolean, note text);
		INSERT INTO %[1]s.readings VALUES
			(1, 9223372036854775807, 1234567890.12, 0.1,
			 '2024-02-29 23:59:58.123456', '2024-02-29 23:59:58+05:30', '2024-02-29', true,
			 E'O''Brien, "Zoë"\nline 2 日本'),
			(-2, -9223372036854775808, -0.01, -2.5,
			 '1969-12-31 00:00:00', '1969-12-31 00:00:00+00', '1900-01-01', false, ''),
			(3, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL);`, schema)); err != nil {
		t.Fatal(err)
	}

	eng := newEngine(t)
	if err := source.Register(eng, config.Source{
		Name: "readings", Type: "postgres", DSN: dsn, Table: "readings",
		Options: map[string]string{"schema": schema},
	}); err != nil {
		t.Fatal(err)
	}
	if n, err := eng.CountTable("readings"); err != nil || n != 3 {
		t.Fatalf("got %d rows, error %v; want 3 rows", n, err)
	}

	// Each expression is cast to text in DuckDB. epoch_us keeps the timestamptz
	// check independent of the machine's time zone.
	const null = "<null>"
	columns := []struct{ expr, wantType string }{
		{"big", "BIGINT"}, {"price", "DECIMAL(12,2)"}, {"ratio", "DOUBLE"},
		{"ts", "TIMESTAMP"}, {"epoch_us(ts_tz)", "BIGINT"}, {"day", "DATE"},
		{"ok", "BOOLEAN"}, {"note", "VARCHAR"},
	}
	want := map[int][]string{
		1: {"9223372036854775807", "1234567890.12", "0.1",
			"2024-02-29 23:59:58.123456", "1709231398000000", "2024-02-29", "true",
			"O'Brien, \"Zoë\"\nline 2 日本"},
		-2: {"-9223372036854775808", "-0.01", "-2.5",
			"1969-12-31 00:00:00", "-86400000000", "1900-01-01", "false", ""},
		3: {null, null, null, null, null, null, null, null},
	}
	for id, values := range want {
		for i, col := range columns {
			got, err := eng.ScalarString(fmt.Sprintf(
				"SELECT coalesce(CAST(%s AS VARCHAR), '%s') FROM readings WHERE id = %d", col.expr, null, id))
			if err != nil {
				t.Fatalf("id %d, %s: %v", id, col.expr, err)
			}
			if got != values[i] {
				t.Errorf("id %d, %s: got %q, want %q", id, col.expr, got, values[i])
			}
		}
	}
	for _, col := range columns {
		got, err := eng.ScalarString("SELECT typeof(" + col.expr + ") FROM readings LIMIT 1")
		if err != nil {
			t.Fatal(err)
		}
		if got != col.wantType {
			t.Errorf("type of %s: got %s, want %s", col.expr, got, col.wantType)
		}
	}
}

// Enums arrive as text: sorted by label, and safe to append to an existing
// table after the enum gains a value.
func TestPostgres_ReadsEnumsAsText(t *testing.T) {
	dsn := testDSN(t)
	schema := newSchema(t, dsn)
	if err := runPSQL(dsn, fmt.Sprintf(`
		CREATE TYPE %[1]s.mood AS ENUM ('sad', 'ok', 'a[]');
		CREATE TABLE %[1]s.moods (id int, mood %[1]s.mood, "a""b 'c' {0}" %[1]s.mood, "select" %[1]s.mood[], note text);
		INSERT INTO %[1]s.moods VALUES
			(1, 'sad', 'a[]', '{ok,NULL,"a[]"}', 'x'), (2, 'ok', NULL, NULL, 'y'), (3, 'a[]', 'ok', '{}', 'z');`, schema)); err != nil {
		t.Fatal(err)
	}
	eng := newEngine(t)
	if err := source.Register(eng, config.Source{
		Name: "moods", Type: "postgres", DSN: dsn, Table: "moods",
		Options: map[string]string{"schema": schema},
	}); err != nil {
		t.Fatal(err)
	}
	for query, want := range map[string]string{
		"SELECT string_agg(column_name || ' ' || column_type, ', ') FROM (DESCRIBE moods)": `id INTEGER, mood VARCHAR, a"b 'c' {0} VARCHAR, select VARCHAR[], note VARCHAR`,
		"SELECT string_agg(mood, ' ' ORDER BY mood) FROM moods":                            "a[] ok sad",
		`SELECT string_agg(coalesce("a""b 'c' {0}", '-'), ' ' ORDER BY id) FROM moods`:     "a[] - ok",
		`SELECT string_agg(coalesce("select"::VARCHAR, '-'), ' ' ORDER BY id) FROM moods`:  "[ok, NULL, 'a[]'] - []",
	} {
		if got, err := eng.ScalarString(query); err != nil || got != want {
			t.Errorf("%s:\ngot  %q, error %v\nwant %q", query, got, err, want)
		}
	}
}

// Two schemas hold a table of the same name, so reading the wrong one shows.
func TestPostgres_UsesConfiguredSchema(t *testing.T) {
	dsn := testDSN(t)
	eng := newEngine(t)
	for _, label := range []string{"first", "second"} {
		schema := newSchema(t, dsn)
		if err := runPSQL(dsn, fmt.Sprintf(
			"CREATE TABLE %s.items AS SELECT '%s'::text AS label", schema, label)); err != nil {
			t.Fatal(err)
		}
		if err := source.Register(eng, config.Source{
			Name: label, Type: "postgres", DSN: dsn, Table: "items",
			Options: map[string]string{"schema": schema},
		}); err != nil {
			t.Fatal(err)
		}
		got, err := eng.ScalarString("SELECT label FROM " + label)
		if err != nil {
			t.Fatal(err)
		}
		if got != label {
			t.Errorf("source %q read %q", label, got)
		}
	}
}

// DuckDB splits a table into page ranges and sends a query for each one. Raising
// relpages makes small tables look large, so the test can count those queries.
func TestPostgres_LookupInLargeTableSendsFewQueries(t *testing.T) {
	dsn := testDSN(t)
	schema := newSchema(t, dsn)
	namesake := newSchema(t, dsn) // its tiny table "large" must not count
	for _, table := range []struct {
		schema, name string
		pages        int
	}{{schema, "large", 1_300_000}, {schema, "small", 8_000}, {namesake, "large", 5}} {
		if err := runPSQL(dsn, fmt.Sprintf(`
			CREATE TABLE %[1]s.%[2]s (id int PRIMARY KEY, label text) WITH (autovacuum_enabled = false);
			INSERT INTO %[1]s.%[2]s SELECT i, '%[2]s' || i FROM generate_series(1, 1000) i;
			UPDATE pg_class SET relpages = %[3]d WHERE oid = '%[1]s.%[2]s'::regclass;`,
			table.schema, table.name, table.pages)); err != nil {
			if strings.Contains(err.Error(), "permission denied for table pg_class") {
				t.Skipf("the role in %s must be a superuser to run this test", postgresDSNVar)
			}
			t.Fatal(err)
		}
	}
	for _, tt := range []struct {
		table, options string // options is PGOPTIONS
		readsAll       bool
		want           int64
	}{
		{"large", "", true, 16},
		{"large", "", false, 1300},
		{"small", "", true, 8},
		// A longer query could hit these timeouts.
		{"large", "-c statement_timeout=60s", true, 1300},
		{"large", "-c idle_in_transaction_session_timeout=60s", true, 1300},
		{"large", "-c idle_in_transaction_session_timeout=1d", true, 16},
	} {
		t.Run(fmt.Sprint(tt.table, tt.options, tt.readsAll), func(t *testing.T) {
			t.Setenv("PGOPTIONS", tt.options)
			eng := newEngine(t)
			if err := source.Register(eng, config.Source{
				Name: "s", Type: "postgres", DSN: dsn, Table: tt.table,
				Options: map[string]string{"schema": schema}, ReadsAll: tt.readsAll,
			}); err != nil {
				t.Fatal(err)
			}
			if err := eng.Exec("CALL enable_logging('PostgresQueryLog')"); err != nil {
				t.Fatal(err)
			}
			got, err := eng.ScalarString("SELECT string_agg(label, ',') FROM s WHERE id = 7")
			if err != nil || got != tt.table+"7" {
				t.Fatalf("got %q, error %v; want %q", got, err, tt.table+"7")
			}
			n, err := eng.ScalarInt64("SELECT count(*) FROM duckdb_logs WHERE message LIKE '%COPY (SELECT%'")
			if err != nil {
				t.Fatal(err)
			}
			if n != tt.want {
				t.Errorf("sent %d queries, want %d", n, tt.want)
			}
		})
	}

	// The runner decides from the transform and the checks.
	for _, tt := range []struct{ where, check, want string }{
		{"id = 7", "SELECT 1", "81250"},
		{"lower(label) = 'large7' LIMIT 1", "SELECT 1", "1000"},
		{"id = 7", "SELECT count(*) FROM large", "1000"},
	} {
		out := filepath.Join(t.TempDir(), "out.csv")
		if _, err := runner.Run(&config.Pipeline{
			Name: "pages",
			Sources: []config.Source{{Name: "large", Type: "postgres", DSN: dsn, Table: "large",
				Options: map[string]string{"schema": schema}}},
			Transform: "SELECT current_setting('pg_pages_per_task') AS pages FROM large WHERE " + tt.where,
			Validate:  []config.Assertion{{Name: "c", SQL: tt.check}},
			Output:    config.Output{Type: "csv", Path: out},
		}); err != nil {
			t.Fatal(err)
		}
		if got, err := os.ReadFile(out); err != nil || string(got) != "pages\n"+tt.want+"\n" {
			t.Errorf("%s, check %s: got %q, error %v; want %s", tt.where, tt.check, got, err, tt.want)
		}
	}
}

func TestPostgres_MissingTable(t *testing.T) {
	dsn := testDSN(t)
	err := source.Register(newEngine(t), config.Source{
		Name: "crm", Type: "postgres", DSN: dsn, Table: "no_such_table",
		Options: map[string]string{"schema": newSchema(t, dsn)},
	})
	if err == nil {
		t.Fatal("expected an error for a missing table")
	}
	for _, want := range []string{`source "crm"`, "no_such_table", "does not exist"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error does not contain %q:\n%s", want, err)
		}
	}
	assertNoSecret(t, err, dsn)
}

// silentServer accepts connections and never answers. It returns its port.
func silentServer(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	return l.Addr().(*net.TCPAddr).Port
}

// The error comes from the setting in use here. TestSilentServer checks which
// setting that is, without waiting.
func TestPostgres_ConnectTimeout(t *testing.T) {
	port := silentServer(t)
	keyword := fmt.Sprintf("host=127.0.0.1 port=%d user=w password=SEKRET123", port)
	service := filepath.Join(t.TempDir(), "pg_service.conf")
	if err := os.WriteFile(service, []byte("[crm]\nconnect_timeout=2\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PGSERVICEFILE", service)
	for _, tt := range []struct{ name, dsn, env string }{
		{"keyword", keyword + " connect_timeout=2", ""},
		{"uri", fmt.Sprintf("postgresql://w:SEKRET123@127.0.0.1:%d/postgres?connect_timeout=2", port), ""},
		{"environment", keyword, "2"},
		{"service file", keyword + " service=crm", ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if tt.env != "" {
				t.Setenv("PGCONNECT_TIMEOUT", tt.env)
			}
			start := time.Now()
			err := source.Register(newEngine(t), config.Source{Name: "crm", Type: "postgres", DSN: tt.dsn, Table: "x"})
			if err == nil || !strings.Contains(err.Error(), "timeout expired") {
				t.Fatalf("want a timeout error, got: %v", err)
			}
			if took := time.Since(start); took > 20*time.Second { // the default is 30
				t.Errorf("the error came after %s", took)
			}
			assertNoSecret(t, err, "SEKRET")
		})
	}
}

// The settings for a server that disappears must suit a real one. The attached
// database's path shows them. Those from the DSN come last, so they win.
func TestPostgres_SilentServerSettings(t *testing.T) {
	dsn := testDSN(t)
	schema := newSchema(t, dsn)
	if err := runPSQL(dsn, "CREATE TABLE "+schema+".one AS SELECT 1 AS id"); err != nil {
		t.Fatal(err)
	}
	eng := newEngine(t)
	if err := source.Register(eng, config.Source{
		Name: "crm", Type: "postgres", DSN: dsn + " keepalives_idle=7", Table: "one",
		Options: map[string]string{"schema": schema},
	}); err != nil {
		t.Fatal(err)
	}
	got, err := eng.ScalarString("SELECT path FROM duckdb_databases() WHERE database_name = 'pg_crm'")
	if err != nil || !strings.HasPrefix(got, "keepalives_idle='60' ") || !strings.HasSuffix(got, " keepalives_idle='7' ") {
		t.Errorf("settings = %q, error %v; want the default first and the DSN's last", got, err)
	}
}

// startPostgres runs a throwaway server that checks passwords over TCP. It
// returns the port, a DSN for psql that needs no password, and a stop function.
func startPostgres(t *testing.T) (port int, adminDSN string, stop func()) {
	t.Helper()
	bin := ""
	if path, err := exec.LookPath("pg_ctl"); err == nil {
		bin = filepath.Dir(path)
	} else if found, _ := filepath.Glob("/usr/lib/postgresql/*/bin/pg_ctl"); len(found) > 0 {
		bin = filepath.Dir(found[len(found)-1])
	} else {
		t.Skip("install the Postgres server programs (initdb, pg_ctl) to run this test")
	}
	dir, err := os.MkdirTemp("", "wpg") // short, because it holds the socket
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	run := func(script string) error {
		cmd := exec.Command("sh", "-c", script)
		if os.Geteuid() == 0 { // Postgres refuses to run as root
			cmd = exec.Command("su", "postgres", "-s", "/bin/sh", "-c", script)
		}
		cmd.Dir = dir
		if out, err := cmd.CombinedOutput(); err != nil {
			return fmt.Errorf("%w\n%s", err, out)
		}
		return nil
	}
	if os.Geteuid() == 0 {
		if out, err := exec.Command("chown", "postgres", dir).CombinedOutput(); err != nil {
			t.Skipf("running as root needs a postgres user: %s", out)
		}
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port = l.Addr().(*net.TCPAddr).Port
	_ = l.Close()
	if err := run(fmt.Sprintf(`%[1]s/initdb -D %[2]s/data -U postgres --auth-local=trust --auth-host=scram-sha-256 &&
		%[1]s/pg_ctl -D %[2]s/data -l %[2]s/log -w -o '-p %[3]d -h 127.0.0.1 -k %[2]s' start`, bin, dir, port)); err != nil {
		t.Fatal(err)
	}
	stopped := false
	stop = func() {
		if stopped {
			return
		}
		stopped = true
		if err := run(fmt.Sprintf("%s/pg_ctl -D %s/data -m immediate -w stop", bin, dir)); err != nil {
			t.Errorf("stop postgres: %v", err)
		}
	}
	t.Cleanup(stop)
	return port, fmt.Sprintf("host=%s port=%d user=postgres dbname=postgres", dir, port), stop
}

func TestPostgres_PasswordServer(t *testing.T) {
	port, admin, stop := startPostgres(t)
	const hard = `SE K'R"E\T%20@/:?#&=x`
	for _, sql := range []string{
		`CREATE ROLE plain LOGIN PASSWORD 'SEKRET=='`,
		`CREATE ROLE hard LOGIN PASSWORD '` + strings.ReplaceAll(hard, "'", "''") + `'`,
		`CREATE DATABASE other`,
		`CREATE TABLE base AS SELECT 1 AS id, 'main' AS label`,
		`CREATE VIEW a_view AS SELECT id + 1 AS id, label FROM base`,
		`CREATE TABLE "Mixed Case" AS SELECT 3 AS id, 'mixed' AS label`,
		`CREATE TABLE parts (id int, label text) PARTITION BY LIST (id)`,
		`CREATE TABLE parts_4 PARTITION OF parts FOR VALUES IN (4)`,
		`CREATE TABLE parts_5 PARTITION OF parts FOR VALUES IN (5)`,
		`INSERT INTO parts VALUES (4, 'four'), (5, 'five')`,
		`GRANT SELECT ON ALL TABLES IN SCHEMA public TO plain, hard`,
	} {
		if err := runPSQL(admin, sql); err != nil {
			t.Fatal(err)
		}
	}
	if err := runPSQL(strings.Replace(admin, "dbname=postgres", "dbname=other", 1),
		`CREATE TABLE base AS SELECT 9 AS id, 'other' AS label; GRANT SELECT ON base TO hard`); err != nil {
		t.Fatal(err)
	}

	encoded := strings.ReplaceAll(url.QueryEscape(hard), "+", "%20")
	quoted := strings.NewReplacer(`\`, `\\`, `'`, `\'`).Replace(hard)
	secrets := []string{"SEKRET", hard, encoded, quoted, "SE K", "SE%20K"}
	keyword := func(rest string) string { return fmt.Sprintf("host=127.0.0.1 port=%d %s", port, rest) }
	uri := func(user, rest string) string { return fmt.Sprintf("postgresql://%s127.0.0.1:%d/%s", user, port, rest) }
	register := func(eng *engine.Engine, name, dsn, table string) error {
		return source.Register(eng, config.Source{Name: name, Type: "postgres", DSN: dsn, Table: table})
	}
	assertRows := func(t *testing.T, eng *engine.Engine, name, want string) {
		t.Helper()
		got, err := eng.ScalarString("SELECT string_agg(id || label, ',' ORDER BY id) FROM " + name)
		if err != nil || got != want {
			t.Errorf("%s: got %q, error %v; want %q", name, got, err, want)
		}
	}

	hardKeyword := keyword("user=hard dbname=postgres password='" + quoted + "'")
	for name, dsn := range map[string]string{
		"keyword":               keyword("user=plain password=SEKRET== dbname=postgres"),
		"keyword spaced":        keyword("  user = plain  password = SEKRET==  dbname = postgres "),
		"keyword quoted":        hardKeyword,
		"keyword backslashes":   keyword("user=hard dbname=postgres password=" + strings.ReplaceAll(quoted, " ", `\ `)),
		"keyword settings":      keyword("user=plain password=SEKRET== dbname=postgres sslmode=disable connect_timeout=5"),
		"uri":                   uri("plain:SEKRET==@", "postgres"),
		"uri encoded":           uri("hard:"+encoded+"@", "postgres"),
		"uri query":             uri("", "postgres?user=hard&password="+encoded),
		"uri settings":          uri("plain:SEKRET==@", "postgres?sslmode=prefer&connect_timeout=5&application_name=a%20b@c"),
		"uri several hosts":     fmt.Sprintf("postgres://plain:SEKRET==@127.0.0.1:1,127.0.0.1:%d/postgres", port),
		"uri database in query": uri("plain:SEKRET==@", "?dbname=postgres"),
	} {
		t.Run("connects/"+name, func(t *testing.T) {
			eng := newEngine(t)
			if err := register(eng, "crm", dsn, "base"); err != nil {
				t.Fatal(err)
			}
			assertRows(t, eng, "crm", "1main")
			assertCatalogHasNoSecret(t, eng, secrets...)
		})
	}

	t.Run("password from the environment", func(t *testing.T) {
		service := filepath.Join(t.TempDir(), "pg_service.conf")
		if err := os.WriteFile(service, []byte("[crm]\nuser=plain\npassword=SEKRET==\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		check := func(dsn string) {
			t.Helper()
			eng := newEngine(t)
			if err := register(eng, "crm", dsn, "base"); err != nil {
				t.Errorf("%s: %v", dsn, err)
				return
			}
			assertRows(t, eng, "crm", "1main")
		}
		t.Setenv("PGSERVICEFILE", service)
		check(uri("", "postgres?service=crm"))
		check(keyword("dbname=postgres service=crm"))
		t.Setenv("PGPASSWORD", "SEKRET==")
		check(uri("plain@", "postgres"))
		check(uri("plain:@", "postgres"))
		check(keyword("user=plain dbname=postgres"))
	})

	t.Run("views, partitions and two sources", func(t *testing.T) {
		eng := newEngine(t)
		for _, s := range []struct{ name, dsn, table, want string }{
			{"one", hardKeyword, "base", "1main"},
			{"two", uri("hard:"+encoded+"@", "other"), "base", "9other"},
			{"a_view", hardKeyword, "a_view", "2main"},
			{`"mixed name"`, hardKeyword, "Mixed Case", "3mixed"},
			{"parts", hardKeyword, "parts", "4four,5five"},
		} {
			if err := register(eng, strings.Trim(s.name, `"`), s.dsn, s.table); err != nil {
				t.Fatal(err)
			}
			defer assertRows(t, eng, s.name, s.want) // read after all are registered
		}
	})

	t.Run("role cannot read pg_settings", func(t *testing.T) {
		if err := runPSQL(admin, "REVOKE SELECT ON pg_settings FROM PUBLIC"); err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := runPSQL(admin, "GRANT SELECT ON pg_settings TO PUBLIC"); err != nil {
				t.Fatal(err)
			}
		}()
		eng := newEngine(t)
		if err := source.Register(eng, config.Source{
			Name: "crm", Type: "postgres", DSN: keyword("user=plain password=SEKRET== dbname=postgres"), Table: "base", ReadsAll: true,
		}); err != nil {
			t.Fatal(err)
		}
		assertRows(t, eng, "crm", "1main")
	})

	t.Run("several hosts, first is silent", func(t *testing.T) {
		silent := silentServer(t)
		t.Setenv("PGCONNECT_TIMEOUT", "2")
		eng := newEngine(t)
		if err := register(eng, "crm", fmt.Sprintf("host=127.0.0.1,127.0.0.1 port=%d,%d user=plain password=SEKRET== dbname=postgres", silent, port), "base"); err != nil {
			t.Fatal(err)
		}
		assertRows(t, eng, "crm", "1main")
	})

	for _, tt := range []struct{ name, dsn, want string }{
		{"wrong password", keyword("user=plain password=SEKRET_WRONG dbname=postgres"), `password authentication failed for user "plain"`},
		{"unknown database", uri("plain:SEKRET==@", "nodb"), `database "nodb" does not exist`},
		{"unknown host", "host=nosuch.invalid user=plain password=SEKRET==", `could not translate host name "nosuch.invalid"`},
		{"tls required keyword", keyword("user=plain password=SEKRET== dbname=postgres sslmode=require"), "server does not support SSL"},
		{"tls required uri", uri("plain:SEKRET==@", "postgres?sslmode=require"), "server does not support SSL"},
		{"tls required jdbc", uri("plain:SEKRET==@", "postgres?ssl=true"), "server does not support SSL"},
	} {
		t.Run("fails/"+tt.name, func(t *testing.T) {
			eng := newEngine(t)
			err := register(eng, "crm", tt.dsn, "base")
			if err == nil {
				t.Fatal("expected an error")
			}
			assertNoSecret(t, err, secrets...)
			assertCatalogHasNoSecret(t, eng, secrets...)
			for _, want := range []string{`source "crm"`, "connection failed", tt.want} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("error does not contain %q:\n%s", want, err)
				}
			}
		})
	}

	// Last, because it stops the server.
	t.Run("server stops after registration", func(t *testing.T) {
		eng := newEngine(t)
		if err := register(eng, "kw", hardKeyword, "base"); err != nil {
			t.Fatal(err)
		}
		if err := register(eng, "uri", uri("plain:SEKRET==@", "postgres"), "base"); err != nil {
			t.Fatal(err)
		}
		assertCatalogHasNoSecret(t, eng, secrets...)
		stop()
		for _, name := range []string{"kw", "uri"} {
			err := eng.Materialize("result", "SELECT * FROM "+name)
			if err == nil || !strings.Contains(err.Error(), "Unable to connect") {
				t.Fatalf("%s: expected a connection error, got: %v", name, err)
			}
			assertNoSecret(t, err, secrets...)
		}
	})
}
