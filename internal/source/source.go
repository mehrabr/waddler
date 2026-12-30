package source

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"

	"github.com/klauspost/compress/zstd"
	"github.com/mehrabr/waddler/internal/config"
	"github.com/mehrabr/waddler/internal/engine"
	"github.com/mehrabr/waddler/internal/secret"
	"github.com/mehrabr/waddler/internal/sqlutil"
)

// Register makes a source available to the transform as a view named s.Name.
func Register(eng *engine.Engine, s config.Source) error {
	switch s.Type {
	case "csv":
		return registerFile(eng, s, "read_csv_auto")
	case "json":
		return registerFile(eng, s, "read_json_auto")
	case "parquet":
		return registerFile(eng, s, "read_parquet")
	case "postgres":
		return registerPostgres(eng, s)
	case "motherduck":
		return registerMotherDuck(eng, s)
	default:
		return fmt.Errorf("source: unknown type %q", s.Type)
	}
}

// wholeFile makes DuckDB choose column types from all rows. By default it reads
// the first 20480, and then changes later values that do not fit, without an
// error: 1.5 becomes 2 among whole numbers, and a date loses its time.
const wholeFile = ", sample_size = -1"

func registerFile(eng *engine.Engine, s config.Source, fn string) error {
	info, err := os.Stat(s.Path)
	if os.IsNotExist(err) {
		return fmt.Errorf("source %q: file not found: %s", s.Name, s.Path)
	}
	// The path is quoted as a literal so spaces / quotes in the path are safe.
	path := sqlutil.QuoteLiteral(escapeGlob(s.Path))
	args := path
	for key := range s.Options {
		if s.Type != "csv" {
			return fmt.Errorf("source %q: option %q is not supported for %s", s.Name, key, s.Type)
		}
	}
	switch {
	case s.Type != "parquet" && err == nil && info.IsDir():
		err = errors.New("this is a directory; name one file")
	case s.Type == "csv":
		args, err = checkCSV(eng, s.Path, path, s.Options)
	case s.Type == "json":
		err = checkJSON(s.Path)
		args += wholeFile
	}
	if err != nil {
		return fmt.Errorf("source %q: %s: %w", s.Name, s.Path, err)
	}
	if err := eng.CreateView(s.Name, fmt.Sprintf("SELECT * FROM %s(%s)", fn, args)); err != nil {
		return fmt.Errorf("source %q: %w", s.Name, err)
	}
	return nil
}

// escapeGlob makes DuckDB read data[1].csv as a name, not as a pattern. In a
// pattern a backslash splits folders, so [[-]], the range [ to ], stands for it.
func escapeGlob(path string) string {
	if !strings.ContainsAny(path, "[*?") {
		return path
	}
	return strings.NewReplacer("[", "[[]", "*", "[*]", "?", "[?]", `\`, "[[-]]").Replace(path)
}

var (
	errEmpty = errors.New("the file is empty")
	csvLine  = regexp.MustCompile(`CSV Error on Line: (\d+)`)
)

const csvHint = "fix stray quotes and rows with more or fewer columns than the others, or describe the file under options: " +
	`skip (number of lines above the header), comment (such as "#"), delim (such as ";")`

// checkCSV returns the read_csv_auto arguments for path. Left to itself, DuckDB
// does not fail on uneven rows: it skips lines until the rest is even, or reads
// each line as one column. So skip and comment are always set here, and a file
// that loads as one column must not have a delimiter outside quotes. The quote is
// set too: DuckDB may take apostrophes for quotes and join rows between them.
func checkCSV(eng *engine.Engine, file, path string, options map[string]string) (string, error) {
	skip, comment, delims, delimArg := 0, "", []string{",", ";", "|", "\t"}, ""
	for key, value := range options {
		switch key {
		case "skip":
			n, err := strconv.Atoi(value)
			if err != nil || n < 0 {
				return "", fmt.Errorf("option skip must be a number of lines, not %q", value)
			}
			skip = n
		case "comment":
			if len(value) != 1 || strings.Contains(" \t\r\n\"\x00", value) {
				return "", fmt.Errorf(`option comment must be one character in quotes, such as "#", not %q`, value)
			}
			comment = value
		case "delim":
			if value == `\t` {
				value = "\t"
			}
			if len(value) != 1 || strings.Contains("\r\n\"\x00", value) {
				return "", fmt.Errorf(`option delim must be one character or \t, not %q`, value)
			}
			delims, delimArg = []string{value}, ", delim = "+sqlutil.QuoteLiteral(value)
		default:
			return "", fmt.Errorf("unknown csv option %q (valid: skip, comment, delim)", key)
		}
	}

	if _, _, err := readEnds(file); err != nil { // DuckDB loads part of a cut .gz or .zst file
		return "", err
	}

	// Find the first row, to skip blank lines above it too. DuckDB does not
	// count comments in skip, so neither does above.
	comment = sqlutil.QuoteLiteral(comment)
	isRow := fmt.Sprintf("(%s = '' OR NOT starts_with(coalesce(line, ''), %s))", comment, comment)
	above, err := eng.ScalarInt64(fmt.Sprintf(`SELECT coalesce((SELECT rows - 1 FROM (
		SELECT line, row_number() OVER () AS n, count(*) FILTER (WHERE %s) OVER (ROWS UNBOUNDED PRECEDING) AS rows
		FROM read_csv(%s, auto_detect = false, columns = {'line': 'VARCHAR'}, delim = '%s', quote = '', escape = '',
			comment = '', header = false, strict_mode = false)
	) WHERE n > %d AND regexp_matches(line, '\S') AND %s LIMIT 1), -1)`, isRow, path, "\x1f", skip, isRow))
	if err != nil {
		return "", csvError(err)
	}
	if above < 0 && len(options) > 0 {
		return "", errors.New("the file has no rows after skip and comment")
	}
	if above < 0 {
		return "", errEmpty
	}
	fixed := fmt.Sprintf(`%s, skip = %d, comment = %s, quote = '"'`, path, above, comment)
	args := fixed + delimArg

	// If the file loads as one column, these are the settings DuckDB detected.
	detected, err := eng.ScalarString(`SELECT CASE WHEN len(Columns) > 1 THEN '' ELSE
		', escape = ''' || replace(replace(Escape, '(empty)', ''), '''', '''''') || '''' ||
		if(NewLineDelimiter = '\r\n', ', new_line = ''\r\n''', '') END FROM sniff_csv(` + args + ")")
	if err != nil {
		return "", csvError(err)
	}
	if detected != "" {
		for _, delim := range delims {
			_, err := eng.ScalarInt64("SELECT count(*) FROM read_csv(" + fixed + detected + ", delim = " + sqlutil.QuoteLiteral(delim) +
				", auto_detect = false, header = false, columns = {'line': 'VARCHAR'})")
			if err != nil {
				line := csvLine.FindStringSubmatch(err.Error())
				if line == nil {
					return "", csvError(err)
				}
				return "", fmt.Errorf("the file loads as one column, but line %s has %q: %s; "+
					"if it is one column, set delim to a character it does not have", line[1], delim, csvHint)
			}
		}
		// Without new_line, DuckDB can lose the first row of a CRLF file with one column.
		args = fixed + delimArg + detected
	}
	// The sniffer reads only the start of the file. Counting checks every row.
	if _, err := eng.ScalarInt64("SELECT count(*) FROM read_csv_auto(" + args + ")"); err != nil {
		return "", csvError(err)
	}
	columnTypes, err := csvTypes(eng, fixed, args, detected == "")
	if err != nil {
		return "", csvError(err)
	}
	return columnTypes, nil
}

// csvTypes adds the column types to args, chosen from the whole file. They are
// chosen once and fixed: DuckDB would detect them again each time the file is
// used, and that is slow. The delimiter and header stay as DuckDB finds them in
// the start of the file, because that is how the rows were checked.
func csvTypes(eng *engine.Engine, fixed, args string, findDelim bool) (string, error) {
	var delim, header, columns, formats string
	if err := eng.QueryRow("SELECT Delimiter, HasHeader::VARCHAR FROM sniff_csv("+args+")", &delim, &header); err != nil {
		return "", err
	}
	if findDelim {
		args = fixed + ", delim = " + sqlutil.QuoteLiteral(delim)
	}
	header = ", header = " + header
	// Fixing the header changes the types that DuckDB finds, so that is done only
	// if the whole file would move it.
	// The usual date format is left out: with it, DuckDB reads infinity as 1900-01-01.
	const settings = `SELECT ', header = ' || HasHeader, to_json(Columns)::VARCHAR,
		coalesce(format(', dateformat = ''{}''', replace(nullif(DateFormat, '%Y-%m-%d'), '''', '''''')), '') ||
		coalesce(format(', timestampformat = ''{}''', replace(TimestampFormat, '''', '''''')), '')
		FROM sniff_csv(`
	var moved string
	err := eng.QueryRow(settings+args+", sample_size = -1)", &moved, &columns, &formats)
	args += header
	if err == nil && moved != header {
		err = eng.QueryRow(settings+args+", sample_size = -1)", &moved, &columns, &formats)
	}
	if err != nil {
		return "", err
	}
	var found []struct{ Name, Type string }
	if err := json.Unmarshal([]byte(columns), &found); err != nil {
		return "", err
	}
	withTypes := func() string {
		types := make([]string, len(found))
		for i, c := range found {
			types[i] = sqlutil.QuoteLiteral(c.Type)
		}
		return args + ", types = [" + strings.Join(types, ", ") + "]"
	}
	// DuckDB can choose TIMESTAMP although a late value has a time zone, and drop the zone.
	for i, c := range found {
		if c.Type != "TIMESTAMP" {
			continue
		}
		found[i].Type = "VARCHAR"
		zones, err := eng.ScalarInt64(fmt.Sprintf(`SELECT count(*) FROM read_csv_auto(%[1]s)
			WHERE regexp_matches(%[2]s, ':\d\d?(\.\d+)?\s*([+-]\d\d?(:?\d\d)*|[A-Za-z][A-Za-z/_]*)\s*$')
			AND NOT regexp_matches(%[2]s, '(?i)[ap]\.?m\.?\s*$')`, withTypes(), sqlutil.QuoteIdent(c.Name)))
		if err != nil {
			return "", err
		}
		if zones == 0 {
			found[i].Type = c.Type
		}
	}
	return withTypes() + formats, nil
}

// csvError swaps DuckDB's list of settings, which a pipeline cannot use, for those it can.
func csvError(err error) error {
	reason, _, _ := strings.Cut(err.Error(), "\nThe search space")
	reason, _, _ = strings.Cut(reason, "\nPossible")
	reason, _, _ = strings.Cut(reason, "\n\nLINE 1")
	return fmt.Errorf("%s\n%s", reason, csvHint)
}

// checkJSON fails on a blank file, and on an array without its closing bracket:
// DuckDB loads one that is cut off after a comma.
func checkJSON(file string) error {
	first, last, err := readEnds(file)
	switch {
	case err != nil:
		return err
	case first == 0:
		return errEmpty
	case first == '[' && last != ']':
		return errors.New("the JSON array has no closing ]; the file may be cut off")
	}
	return nil
}

// readEnds reads a whole file, unpacking gzip and zstd, and returns its first and
// last bytes that are not space, or 0. It fails if packed data is cut off or corrupt.
func readEnds(file string) (first, last byte, err error) {
	f, err := os.Open(file)
	if err != nil {
		return 0, 0, err
	}
	defer f.Close()
	buffered := bufio.NewReader(f)
	var r io.Reader = buffered
	if magic, _ := buffered.Peek(2); string(magic) == "\x1f\x8b" {
		if r, err = gzip.NewReader(buffered); err != nil {
			return 0, 0, fmt.Errorf("the gzip file is cut off or corrupt: %w", err)
		}
	} else if strings.HasSuffix(file, ".zst") {
		z, err := zstd.NewReader(buffered, zstd.WithDecoderMaxWindow(128<<20)) // as in DuckDB
		if err != nil {
			return 0, 0, err
		}
		defer z.Close()
		r = z
	}
	for buf := make([]byte, 1<<16); ; {
		n, err := r.Read(buf)
		text := bytes.TrimSpace(bytes.TrimPrefix(buf[:n], []byte("\ufeff")))
		if len(text) > 0 {
			if first == 0 {
				first = text[0]
			}
			last = text[len(text)-1]
		}
		if err == io.EOF {
			return first, last, nil
		}
		if err != nil {
			return 0, 0, fmt.Errorf("the file is cut off or corrupt: %w", err)
		}
	}
}

// registerPostgres reads a Postgres table through ATTACH alias "pg_<source.name>".
// Passwords go only into a DuckDB secret, as bound parameters: DuckDB repeats
// SQL text and connection strings in errors, view definitions and its catalog.
func registerPostgres(eng *engine.Engine, s config.Source) error {
	if s.DSN == "" {
		return fmt.Errorf("source %q: postgres requires a 'dsn' field", s.Name)
	}
	if s.Table == "" {
		return fmt.Errorf("source %q: postgres requires a 'table' field", s.Name)
	}
	dsn, err := secret.Expand(s.DSN) // allow dsn: ${CRM_DSN}
	if err != nil {
		if bareDollar.MatchString(s.DSN) { // err may name part of a password like pa$word
			err = errors.New("the dsn has a '$' outside ${VAR}, or an unset variable; put the whole dsn in one variable")
		}
		return fmt.Errorf("source %q: %w", s.Name, err)
	}
	conn, passwords, err := splitDSN(dsn)
	if err != nil {
		return fmt.Errorf("source %q: postgres connection failed: %w", s.Name, err)
	}
	for _, stmt := range []string{"INSTALL postgres", "LOAD postgres"} {
		if err := eng.Exec(stmt); err != nil {
			return fmt.Errorf("source %q: load postgres extension: %w", s.Name, err)
		}
	}
	alias := sqlutil.QuoteIdent("pg_" + s.Name)
	params, args := "", []any{}
	for key, value := range passwords {
		params += ", " + key + " ?"
		args = append(args, value)
	}
	if err := eng.Exec("CREATE TEMPORARY SECRET "+alias+" (TYPE postgres"+params+")", args...); err != nil {
		return fmt.Errorf("source %q: create postgres secret: %w", s.Name, err)
	}
	attachSQL := fmt.Sprintf("ATTACH %s AS %s (TYPE postgres, SECRET %s, READ_ONLY)", sqlutil.QuoteLiteral(conn), alias, alias)
	if err := eng.Exec(attachSQL); err != nil {
		if strings.Contains(err.Error(), "invalid connection option") { // may be passwd=..., or part of a password
			err = errors.New("the dsn has an option Postgres does not know; " + quoteHint)
		}
		return fmt.Errorf("source %q: postgres connection failed: %w", s.Name, err)
	}
	schema := s.Options["schema"]
	if schema == "" {
		schema = "public"
	}
	table := fmt.Sprintf("%s.%s.%s", alias, sqlutil.QuoteIdent(schema), sqlutil.QuoteIdent(s.Table))
	// Read enums as text: they sort by label, and an append still works after the enum gains a value.
	// The page count comes with them, in one transaction. That takes no more round trips than reading
	// the enums alone without BEGIN, because the driver prepares and runs each statement separately.
	info, err := eng.ScalarString(`BEGIN; SET VARIABLE waddler_table = (
		SELECT coalesce(string_agg(format('CAST("{0}" AS VARCHAR{1}) AS "{0}"',
		replace(column_name, '"', '""'), regexp_extract(column_type, '(\[\])*$')), ', '), '') || ';' || (` + pagesSQL(alias, schema, s.Table) + `)
		FROM (DESCRIBE ` + table + `) WHERE starts_with(column_type, 'ENUM(')); COMMIT;
		SELECT getvariable('waddler_table')`)
	if err != nil {
		_ = eng.Exec("ROLLBACK")
		return fmt.Errorf("source %q: %w", s.Name, err)
	}
	cut := strings.LastIndex(info, ";")
	casts := info[:cut]
	if !s.StopsEarly { // DuckDB reads each open query to its end, even after a LIMIT is met
		if err := splitScans(eng, info[cut+1:]); err != nil {
			return fmt.Errorf("source %q: %w", s.Name, err)
		}
	}
	if casts != "" {
		casts = " REPLACE (" + casts + ")"
	}
	if err := eng.CreateView(s.Name, "SELECT *"+casts+" FROM "+table); err != nil {
		return fmt.Errorf("source %q: %w", s.Name, err)
	}
	return nil
}

// pagesSQL gets the page count of a table, for splitScans. It gives at most 16,000
// when the session has a timeout that longer queries could hit: one for each
// statement, or one for a connection that waits in its transaction while the others
// finish. Some hosts set the second to a day, which is long enough.
func pagesSQL(db, schema, table string) string {
	catalog := db + ".pg_catalog."
	return `SELECT coalesce(max(least(relpages, (SELECT CASE WHEN count(*) > 0 THEN 16000 END FROM ` + catalog + `pg_settings
			WHERE setting <> '0' AND (name = 'statement_timeout'
				OR name = 'idle_in_transaction_session_timeout' AND TRY_CAST(setting AS BIGINT) < 3600000)))), 0)
		FROM ` + catalog + `pg_class c JOIN ` + catalog + `pg_namespace n ON n.oid = c.relnamespace
		WHERE nspname = ` + sqlutil.QuoteLiteral(schema) + ` AND relname = ` + sqlutil.QuoteLiteral(table)
}

// splitScans sets how many pages of a table each Postgres query reads. DuckDB
// sends one query per 1,000 pages, even to look up one row by primary key, so a
// 5 GB table takes 700 round trips. This makes it about 16 queries, enough for
// the 4 connections DuckDB opens. Tables under 16,000 pages are read as before.
//
// The setting is shared by all sources, so the table that needs the smallest
// value decides. Tables under 2,000 pages use one connection at any value.
func splitScans(eng *engine.Engine, pages string) error {
	n, err := strconv.Atoi(pages)
	if err != nil || n < 2000 {
		return err
	}
	// 1000 means that no source has set it yet, so a table that needs 1000 sets 1001.
	return eng.Exec(fmt.Sprintf(`SET GLOBAL pg_pages_per_task = if(current_setting('pg_pages_per_task') = 1000,
		%[1]d, least(current_setting('pg_pages_per_task'), %[1]d))`, max(n/16, 1001)))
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

// registerMotherDuck reads from a MotherDuck cloud table. The ATTACH alias is
// "md_<source.name>" so two MotherDuck sources in one pipeline get distinct
// aliases. The token comes from the source's token: ${VAR} field, or the
// MOTHERDUCK_TOKEN environment variable.
func registerMotherDuck(eng *engine.Engine, s config.Source) error {
	if s.Table == "" {
		return fmt.Errorf("source %q: motherduck requires a 'table' field", s.Name)
	}
	token, err := motherduckToken(s.Token)
	if err != nil {
		return fmt.Errorf("source %q: %w", s.Name, err)
	}
	dbName := s.Database
	if dbName == "" {
		dbName = "my_db"
	}
	alias := "md_" + s.Name
	conn := fmt.Sprintf("md:%s?motherduck_token=%s", dbName, token)
	attachSQL := fmt.Sprintf("ATTACH %s AS %s", sqlutil.QuoteLiteral(conn), sqlutil.QuoteIdent(alias))
	if err := eng.Exec(attachSQL); err != nil {
		return fmt.Errorf("source %q: attach motherduck (check token and database name): %w", s.Name, err)
	}
	selectSQL := fmt.Sprintf("SELECT * FROM %s.%s", sqlutil.QuoteIdent(alias), sqlutil.QuoteIdent(s.Table))
	return eng.CreateView(s.Name, selectSQL)
}

// motherduckToken resolves a token from the (optional) ${VAR} field, falling
// back to the MOTHERDUCK_TOKEN environment variable.
func motherduckToken(field string) (string, error) {
	if field != "" {
		return secret.Expand(field)
	}
	if tok := os.Getenv("MOTHERDUCK_TOKEN"); tok != "" {
		return tok, nil
	}
	return "", fmt.Errorf("set the MOTHERDUCK_TOKEN environment variable, or a token: ${VAR} field")
}
