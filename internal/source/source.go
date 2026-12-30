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
	if s.Type == "json" && info.Size() > largeJSON && !packedFile.MatchString(s.Path) && anyRowCount(eng, s.SQL) && endsLine(s.Path) {
		if err := fixJSONTypes(eng, s.Name, path); err != nil {
			return fmt.Errorf("source %q: %w", s.Name, err)
		}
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

// isoValue is the text of a date or time that DuckDB reads alike with and without
// detection. Others differ: a time zone is dropped, and 24-01-02 is in the year 24.
var isoValue = map[string]string{
	"DATE":      `\d{4}-\d\d-\d\d`,
	"TIMESTAMP": `\d{4}-\d\d-\d\d[ T]\d\d:\d\d:\d\d(\.\d{1,6})?Z?`,
}

// DuckDB reads a small packed file on one thread, but not with the types written out.
var packedFile = regexp.MustCompile(`(?i)\.(gz|zst)$`)

// Up to this size DuckDB reads a file in one piece and on one thread, so rows always
// come in the same order. With the types written out it would use more threads.
var largeJSON int64 = 32 << 20

var numbered = regexp.MustCompile(`(?s)^(.*)_\d+$`)

// endsLine reports whether the file ends with a line break or as an array. DuckDB can
// read a last line without a break on a thread of its own, before the other lines.
func endsLine(file string) bool {
	f, err := os.Open(file)
	if err != nil {
		return false
	}
	defer f.Close()
	last := make([]byte, 1)
	if _, err := f.Seek(-1, io.SeekEnd); err != nil {
		return false
	}
	_, err = f.Read(last)
	return err == nil && (last[0] == '\n' || last[0] == ']')
}

var (
	queryNode = regexp.MustCompile(`"type":"(\w+_NODE)"`)
	fromTable = regexp.MustCompile(`"from_table":(?:\{"type":"(\w+)")?`)
	otherSQL  = regexp.MustCompile(`"class":"SUBQUERY"|"setop_type":"(EXCEPT|INTERSECT)"|"sample":\{`)
	limit     = regexp.MustCompile(`"type":"LIMIT_\w+",("limit":` + constant + `,"offset":(?:null|` + constant + `))?`)
)

// constant matches a plain whole number in a parsed statement.
const constant = `\{"class":"CONSTANT","type":"VALUE_CONSTANT",[^{}]*"value":\{"type":\{"id":"INTEGER","type_info":null\},"is_null":false,"value":(\d+)\}\}`

// largeTopN reports whether a parsed statement may sort rows and keep more than the
// first 5000. DuckDB always holds up to 5000 rows without sorting the rest, but for
// more it goes by the number of rows it expects.
func largeTopN(parsed string) bool {
	if !strings.Contains(parsed, `"orders":[{`) {
		return false
	}
	for _, l := range limit.FindAllStringSubmatch(parsed, -1) {
		rows, err := strconv.Atoi(l[2])
		skipped, _ := strconv.Atoi(l[3]) // empty without an OFFSET
		if err != nil || strings.HasPrefix(l[0], `"type":"LIMIT_PERCENT`) || rows+skipped > 5000 {
			return true
		}
	}
	return false
}

// anyRowCount reports whether DuckDB surely runs the statements in the same way for
// any number of rows, going by its own parser. With the types written out it takes
// every JSON file for 42 rows. That number decides which side of a join it loads, and
// so the order of the rows, and whether a large top-N sorts the whole file in memory.
// DuckDB also makes joins from subqueries in expressions, EXCEPT and INTERSECT.
func anyRowCount(eng *engine.Engine, statements []string) bool {
	for _, sql := range statements {
		parsed, err := eng.ScalarString("SELECT json_serialize_sql(" + sqlutil.QuoteLiteral(sql) + "::VARCHAR)::VARCHAR")
		if err != nil || !strings.HasPrefix(parsed, `{"error":false`) || otherSQL.MatchString(parsed) || largeTopN(parsed) {
			return false
		}
		for _, node := range queryNode.FindAllStringSubmatch(parsed, -1) {
			if node[1] != "SELECT_NODE" && node[1] != "SET_OPERATION_NODE" {
				return false
			}
		}
		for _, from := range fromTable.FindAllStringSubmatch(parsed, -1) {
			if from[1] != "BASE_TABLE" && from[1] != "SUBQUERY" && from[1] != "EMPTY" {
				return false
			}
		}
	}
	return len(statements) > 0
}

// fixJSONTypes replaces the view name of the JSON file path with one that has the
// same columns and types written out. DuckDB would read the whole file to detect
// them again each time the view is used, and that is slow. A file that could give
// other values that way keeps its view.
func fixJSONTypes(eng *engine.Engine, name, path string) error {
	// duckdb_columns() asks every attached database for its tables. That can be slow
	// or fail, so a JSON source listed after a Postgres one also keeps its view.
	// DESCRIBE would not ask them, but it detects the types again.
	databases, err := eng.ScalarInt64("SELECT count(*) FROM duckdb_databases() WHERE NOT internal")
	if err != nil || databases > 1 {
		return err
	}
	found, err := eng.ScalarString("SELECT to_json(list({'Name': column_name, 'Type': data_type} ORDER BY column_index))::VARCHAR " +
		"FROM duckdb_columns() WHERE NOT internal AND database_name = current_database() AND schema_name = 'main' AND table_name = " + sqlutil.QuoteLiteral(name))
	if err != nil {
		return err
	}
	var columns []struct{ Name, Type string }
	if err := json.Unmarshal([]byte(found), &columns); err != nil {
		return err
	}
	if len(columns) == 1 && columns[0].Name == "json" { // the rows may not be objects
		return nil
	}
	names := map[string]bool{}
	for _, c := range columns {
		names[strings.ToLower(c.Name)] = true
	}
	var types, texts []string // texts are the types with dates as text
	odd := "false"
	for i, c := range columns {
		// DuckDB renames an empty key to C and its position, and the key A next to a to A_1.
		renamed := numbered.FindStringSubmatch(strings.ToLower(c.Name))
		if c.Name == fmt.Sprintf("C%d", i) || renamed != nil && names[renamed[1]] {
			return nil
		}
		field := sqlutil.QuoteLiteral(c.Name) + ": "
		types = append(types, field+sqlutil.QuoteLiteral(c.Type))
		if iso := isoValue[c.Type]; iso != "" {
			texts = append(texts, field+"'VARCHAR'")
			odd += " OR NOT regexp_full_match(" + sqlutil.QuoteIdent(c.Name) + ", '" + iso + "')"
		} else if strings.Contains(c.Type, "DATE") || strings.Contains(c.Type, "TIMESTAMP") { // inside another type
			return nil
		}
	}
	read := func(columns []string) string {
		return "read_json_auto(" + path + ", records = true, columns = {" + strings.Join(columns, ", ") + "})"
	}
	if len(texts) > 0 {
		odds, err := eng.ScalarInt64("SELECT count(*) FROM (SELECT 1 FROM " + read(texts) + " WHERE " + odd + " LIMIT 1)")
		if err != nil || odds > 0 {
			return nil // the view reports the error if the transform uses these columns
		}
	}
	// This fails if a type has a key with no name, which DuckDB prints without quotes.
	// The first view is then still there.
	_ = eng.CreateView(name, "SELECT * FROM "+read(types))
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
	casts, err := eng.ScalarString(`SELECT coalesce(string_agg(format('CAST("{0}" AS VARCHAR{1}) AS "{0}"',
		replace(column_name, '"', '""'), regexp_extract(column_type, '(\[\])*$')), ', '), '')
		FROM (DESCRIBE ` + table + `) WHERE starts_with(column_type, 'ENUM(')`)
	if err != nil {
		return fmt.Errorf("source %q: %w", s.Name, err)
	}
	if casts != "" {
		casts = " REPLACE (" + casts + ")"
	}
	if err := eng.CreateView(s.Name, "SELECT *"+casts+" FROM "+table); err != nil {
		return fmt.Errorf("source %q: %w", s.Name, err)
	}
	return nil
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
