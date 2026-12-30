package source

import (
	"errors"
	"fmt"
	"net/url"
	"os"
	"regexp"
	"strings"

	"github.com/mehrabr/waddler/internal/config"
	"github.com/mehrabr/waddler/internal/engine"
	"github.com/mehrabr/waddler/internal/secret"
	"github.com/mehrabr/waddler/internal/sqlutil"
)

// registerPostgres reads a Postgres table through ATTACH alias "pg_<source.name>".
// Passwords go only into a DuckDB secret, as bound parameters: DuckDB repeats
// SQL text and connection strings in errors, view definitions and its catalog.
func registerPostgres(eng *engine.Engine, s config.Source) error {
	if s.DSN == "" {
		return fmt.Errorf("postgres requires a 'dsn' field")
	}
	if s.Table == "" {
		return fmt.Errorf("postgres requires a 'table' field")
	}
	dsn, err := expandDSN(s)
	if err != nil {
		return err
	}
	conn, passwords, err := splitDSN(dsn)
	if err != nil {
		return fmt.Errorf("postgres connection failed: %w", err)
	}
	conn = silentServer(conn) + conn
	for _, stmt := range []string{"INSTALL postgres", "LOAD postgres"} {
		if err := eng.Exec(stmt); err != nil {
			return fmt.Errorf("load postgres extension: %w", err)
		}
	}
	alias := sqlutil.QuoteIdent("pg_" + s.Name)
	params, args := "", []any{}
	for key, value := range passwords {
		params += ", " + key + " ?"
		args = append(args, value)
	}
	if err := eng.Exec("CREATE TEMPORARY SECRET "+alias+" (TYPE postgres"+params+")", args...); err != nil {
		return fmt.Errorf("create postgres secret: %w", err)
	}
	attachSQL := fmt.Sprintf("ATTACH %s AS %s (TYPE postgres, SECRET %s, READ_ONLY)", sqlutil.QuoteLiteral(conn), alias, alias)
	if err := eng.Exec(attachSQL); err != nil {
		if strings.Contains(err.Error(), "invalid connection option") { // may be passwd=..., or part of a password
			err = errors.New("the dsn has an option Postgres does not know; " + quoteHint)
		}
		return fmt.Errorf("postgres connection failed: %w", err)
	}
	schema := s.Options["schema"]
	if schema == "" {
		schema = "public"
	}
	table := fmt.Sprintf("%s.%s.%s", alias, sqlutil.QuoteIdent(schema), sqlutil.QuoteIdent(s.Table))
	// Read enums as text: they sort by label, and an append still works after the enum gains a value.
	enums := `SELECT coalesce(string_agg(format('CAST("{0}" AS VARCHAR{1}) AS "{0}"',
		replace(column_name, '"', '""'), regexp_extract(column_type, '(\[\])*$')), ', '), '')
		FROM (DESCRIBE ` + table + `) WHERE starts_with(column_type, 'ENUM(')`
	casts, err := "", errors.New("not read yet")
	if s.ReadsAll {
		casts, err = readLargeRanges(eng, enums, alias+".pg_catalog.", schema, s.Table)
	}
	if err != nil { // also when the role may not read the catalog
		casts, err = eng.ScalarString(enums)
	}
	if err != nil {
		return err
	}
	if casts != "" {
		casts = " REPLACE (" + casts + ")"
	}
	return eng.CreateView(s.Name, "SELECT *"+casts+" FROM "+table)
}

// readLargeRanges returns the result of the enums query, and sets how many pages of
// the table each Postgres query reads. DuckDB sends one query per 1,000 pages, even
// to look up one row by primary key, so a 5 GB table takes 700 round trips. This
// makes it about 16 queries, enough for the 4 connections DuckDB opens.
//
// Only for a table that is read to the end: when DuckDB stops early, it still
// receives the rest of each open query. The setting stays at 1,000 for a smaller
// table, and when the session has a timeout that a longer query could hit: one for
// each statement, or one for a connection that waits in its transaction while the
// others finish. Some hosts set the second to a day, which is long enough.
//
// The transaction saves as many round trips as the catalog queries take. Without
// it, the driver prepares and runs the enums query in separate transactions.
func readLargeRanges(eng *engine.Engine, enums, catalog, schema, table string) (string, error) {
	casts, err := eng.ScalarString(`BEGIN; SET VARIABLE waddler_casts = (` + enums + `);
		SET VARIABLE waddler_pages = (SELECT max(relpages)
			FROM ` + catalog + `pg_class c JOIN ` + catalog + `pg_namespace n ON n.oid = c.relnamespace
			WHERE nspname = ` + sqlutil.QuoteLiteral(schema) + ` AND relname = ` + sqlutil.QuoteLiteral(table) + `
			AND (SELECT count(*) FROM ` + catalog + `pg_settings WHERE setting <> '0' AND (name = 'statement_timeout'
				OR name = 'idle_in_transaction_session_timeout' AND TRY_CAST(setting AS BIGINT) < 3600000)) = 0);
		COMMIT;
		SET GLOBAL pg_pages_per_task = greatest(1000, coalesce(getvariable('waddler_pages'), 0) // 16);
		SELECT getvariable('waddler_casts')`)
	if err != nil {
		_ = eng.Exec("ROLLBACK")
	}
	return casts, err
}

// expandDSN allows dsn: ${CRM_DSN}.
func expandDSN(s config.Source) (string, error) {
	dsn, err := secret.Expand(s.DSN)
	if err != nil {
		if bareDollar.MatchString(s.DSN) { // err may name part of a password like pa$word
			err = errors.New("the dsn has a '$' outside ${VAR}, or an unset variable; put the whole dsn in one variable")
		}
		return "", err
	}
	return dsn, nil
}

const quoteHint = "quote a password that has spaces, or percent-encode it in a postgresql:// dsn"

var (
	bareDollar = regexp.MustCompile(`\$[^{]`)
	// user, password, servers, dbname, query. A second "@" does not match: it
	// means an unescaped password, part of which libpq would use as the host.
	dsnURI    = regexp.MustCompile(`(?s)^postgres(?:ql)?://(?:([^:@/]*)(?::([^@/]*))?@)?([^@/?]*)(?:/([^@?]*))?(?:\?(.*))?$`)
	dsnServer = regexp.MustCompile(`^(\[[^\]]*\]|[^:\[\]]*)(?::([0-9]*))?$`)
	dsnQuery  = regexp.MustCompile(`^\w+=[^=&]*(&\w+=[^=&]*)*$`)
	// One key=value setting; the value is quoted, bare or empty.
	dsnSetting = regexp.MustCompile(`(?s)^\s*(\w+)\s*=\s*('(?:[^'\\]|\\.)*'|(?:[^\s'\\]|\\.)(?:[^\s\\]|\\.)*|)\s*`)
	dsnEscape  = regexp.MustCompile(`(?s)\\(.)`)
)

// splitDSN returns dsn in key=value form without its passwords, and the
// passwords by key. Its error never quotes the dsn.
func splitDSN(dsn string) (string, map[string]string, error) {
	invalid := errors.New("the dsn is not valid; " + quoteHint)
	conn, passwords := "", map[string]string{}
	add := func(key, value string) {
		switch key {
		case "password", "sslpassword", "oauth_client_secret", "scram_client_key", "scram_server_key":
			passwords[key] = value
		default:
			if value == "" {
				return
			}
			conn += key + "='" + strings.NewReplacer(`\`, `\\`, `'`, `\'`).Replace(value) + "' "
		}
	}
	m := dsnURI.FindStringSubmatch(dsn)
	if m == nil {
		for rest := dsn; rest != ""; {
			kv := dsnSetting.FindStringSubmatch(rest)
			if kv == nil {
				return "", nil, invalid
			}
			value := kv[2]
			if strings.HasPrefix(value, "'") {
				value = value[1 : len(value)-1]
			}
			add(kv[1], dsnEscape.ReplaceAllString(value, "$1"))
			rest = rest[len(kv[0]):]
		}
		return conn, passwords, nil
	}

	var hosts, ports []string
	for _, server := range strings.Split(m[3], ",") {
		hp := dsnServer.FindStringSubmatch(server)
		if hp == nil {
			return "", nil, invalid
		}
		hosts, ports = append(hosts, strings.Trim(hp[1], "[]")), append(ports, hp[2])
	}
	params := []string{"user=" + m[1], "password=" + m[2], "host=" + strings.Join(hosts, ","),
		"port=" + strings.Join(ports, ","), "dbname=" + m[4]}
	if m[5] != "" {
		if !dsnQuery.MatchString(m[5]) {
			return "", nil, invalid
		}
		params = append(params, strings.Split(strings.Replace(m[5], "ssl=true", "sslmode=require", 1), "&")...)
	}
	for _, param := range params {
		key, value, _ := strings.Cut(param, "=")
		value, err := url.PathUnescape(value)
		if err != nil || strings.Contains(value, "\x00") {
			return "", nil, invalid
		}
		if value != "" { // an empty password would override PGPASSWORD
			add(key, value)
		}
	}
	return conn, passwords, nil
}

// silentServer returns settings that give up on a server that is gone. They go
// before conn, from splitDSN, because the last of two equal settings wins.
// By default Postgres clients wait forever for a server to accept a login, and
// over 2 hours for one that disappears during a read. These allow 30 seconds for
// each host, which is enough for one that has to wake up, and about 5 minutes
// without a sign of life from the server's machine. The keepalives notice that
// while waddler waits for data, and tcp_user_timeout (Linux only) after it sends.
// A service file may set them too, and settings here would override it, so
// nothing is added when one is in use.
func silentServer(conn string) string {
	// A quote inside a value has a backslash before it, so this cannot match one.
	inDSN := strings.Contains(" "+conn, " service='")
	if _, ok := os.LookupEnv("PGSERVICE"); ok || inDSN {
		return ""
	}
	settings := "keepalives_idle='60' keepalives_interval='30' keepalives_count='8' tcp_user_timeout='300000' "
	if _, ok := os.LookupEnv("PGCONNECT_TIMEOUT"); !ok {
		settings += "connect_timeout='30' "
	}
	return settings
}
