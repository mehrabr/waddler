package source

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/url"
	"os"
	"regexp"
	"slices"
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
		return registerFile(eng, s, "read_csv")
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

// Check finds mistakes in s without reading it: a missing file, a directory in
// place of a csv or json file, or an unset variable. Register reports the same
// errors, but only after the sources before s are read.
func Check(s config.Source) error {
	var err error
	switch s.Type {
	case "csv", "json", "parquet":
		err = checkPath(s)
	case "postgres":
		_, err = expandDSN(s)
	case "motherduck":
		if _, err = motherduckToken(s.Token); err != nil {
			err = fmt.Errorf("source %q: %w", s.Name, err)
		}
	}
	return err
}

// checkPath takes a path as a name, never as a pattern or an address.
func checkPath(s config.Source) error {
	info, err := os.Stat(s.Path)
	switch {
	case os.IsNotExist(err):
		return fmt.Errorf("source %q: file not found: %s", s.Name, s.Path)
	case s.Type == "parquet" && err != nil:
		return fmt.Errorf("source %q: %s: %w", s.Name, s.Path, err)
	case s.Type != "parquet" && err == nil && info.IsDir():
		return fmt.Errorf("source %q: %s: this is a directory; name one file", s.Name, s.Path)
	}
	return nil
}

// wholeFile makes DuckDB choose column types from all rows. By default it reads
// the first 20480, and then changes later values that do not fit, without an
// error: 1.5 becomes 2 among whole numbers, and a date loses its time.
const wholeFile = ", sample_size = -1"

// startOfFile is DuckDB's default. It is always given, because csvTypes relies on it.
const startOfFile = ", sample_size = 20480"

func registerFile(eng *engine.Engine, s config.Source, fn string) error {
	if err := checkPath(s); err != nil {
		return err
	}
	// The path is quoted as a literal so spaces / quotes in the path are safe.
	path := sqlutil.QuoteLiteral(escapeGlob(s.Path))
	args := path
	for key := range s.Options {
		if s.Type != "csv" {
			return fmt.Errorf("source %q: option %q is not supported for %s", s.Name, key, s.Type)
		}
	}
	info, err := os.Stat(s.Path)
	large := s.Type == "json" && info != nil && info.Size() > largeJSON
	var changed func() bool
	if large { // before the first read, to notice every change after it
		changed = fileChanged(s.Path)
	}
	switch s.Type {
	case "csv":
		args, err = checkCSV(eng, s.Path, path, s.Options)
	case "json":
		err = checkJSON(s.Path)
		args += wholeFile
	}
	if err != nil {
		return fmt.Errorf("source %q: %s: %w", s.Name, s.Path, err)
	}
	view := fmt.Sprintf("SELECT * FROM %s(%s)", fn, args)
	if err := eng.CreateView(s.Name, view); err != nil {
		return fmt.Errorf("source %q: %w", s.Name, err)
	}
	if large && !packedFile.MatchString(s.Path) && anyRowCount(eng, s.SQL) && endsLine(s.Path) {
		fixed, err := fixJSONTypes(eng, s.Name, path)
		if err != nil {
			return fmt.Errorf("source %q: %w", s.Name, err)
		}
		if fixed {
			eng.OnChange(func() error {
				if !changed() {
					return nil
				}
				changed = func() bool { return false } // from now on DuckDB detects the types each time
				if err := eng.CreateView(s.Name, view); err != nil {
					return fmt.Errorf("source %q: %w", s.Name, err)
				}
				return nil
			}, func() error {
				if changed() {
					return errChanged(s)
				}
				return nil
			})
		}
	}
	return nil
}

// fileChanged returns a function that reports whether the file has changed since:
// another file has its name, or its size, time or first 64 KB differ. A file that is
// gone counts as changed, because it may have changed first, as a rotated log does.
func fileChanged(file string) func() bool {
	before, err := os.Stat(file)
	start, _ := fileStart(file)
	return func() bool {
		now, statErr := os.Stat(file)
		if err != nil || statErr != nil {
			return true
		}
		if !os.SameFile(before, now) || now.Size() != before.Size() || !now.ModTime().Equal(before.ModTime()) {
			return true
		}
		// The time can be the same if the file was written just before the first look.
		startNow, err := fileStart(file)
		return err != nil || !bytes.Equal(startNow, start)
	}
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

// dateParts are what a stated format must have, or for a date must not have.
var dateParts = []*regexp.Regexp{regexp.MustCompile(`%-?d`), regexp.MustCompile(`%(-?m|b|B)`), regexp.MustCompile(`%(-?y|Y)`)}
var timePart = regexp.MustCompile(`%-?[HIMSpfgnzZ]`)

// checkFormat returns the read_csv argument for the option dateformat or timestampformat.
// It refuses MM/DD/YYYY, which DuckDB takes as plain text, and a date format with a
// time, which DuckDB would read and drop.
func checkFormat(eng *engine.Engine, key, format string) (string, error) {
	codes := strings.ReplaceAll(format, "%%", "")
	valid := timePart.MatchString(codes) == (key == "timestampformat")
	for _, part := range dateParts {
		valid = valid && part.MatchString(codes)
	}
	quoted := sqlutil.QuoteLiteral(format)
	if valid { // DuckDB fails on an unknown code
		_, err := eng.ScalarInt64("SELECT count(try_strptime('', " + quoted + "))")
		valid = err == nil
	}
	if !valid {
		example := "%m/%d/%Y"
		if key == "timestampformat" {
			example += " %H:%M:%S"
		}
		return "", fmt.Errorf("option %s must have a day, month and year, %s, such as %q, not %q", key,
			map[string]string{"dateformat": "and no time", "timestampformat": "and a time"}[key], example, format)
	}
	return ", " + key + " = " + quoted, nil
}

// checkCSV returns the read_csv arguments for path. Left to itself, DuckDB
// does not fail on uneven rows: it skips lines until the rest is even, or reads
// each line as one column. So skip and comment are always set here, and a file
// that loads as one column must not have a delimiter outside quotes. The quote is
// set too: DuckDB may take apostrophes for quotes and join rows between them.
func checkCSV(eng *engine.Engine, file, path string, options map[string]string) (string, error) {
	skip, comment, delims, delimArg, formats := 0, "", []string{",", ";", "|", "\t"}, "", ""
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
		case "dateformat", "timestampformat":
			arg, err := checkFormat(eng, key, value)
			if err != nil {
				return "", err
			}
			formats += arg
		default:
			return "", fmt.Errorf("unknown csv option %q (valid: skip, comment, delim, dateformat, timestampformat)", key)
		}
	}

	oneThread, err := quotedLineBreak(file)
	if err != nil {
		return "", err
	}

	// Find the first row, to skip blank lines above it too. DuckDB does not
	// count comments in skip, so neither does above.
	commentArg := sqlutil.QuoteLiteral(comment)
	isRow := fmt.Sprintf("(%s = '' OR NOT starts_with(coalesce(line, ''), %s))", commentArg, commentArg)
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
	fixed := fmt.Sprintf(`%s, skip = %d, comment = %s, quote = '"'`, path, above, commentArg)
	args := fixed + delimArg + formats
	if escapeIsUnused(file) {
		args += ", escape = ''"
	}

	found, err := sniffCSV(eng, args+startOfFile)
	if err != nil {
		return "", csvError(err)
	}
	// With another escape character, quotesClose could miss that rows are left out.
	oneThread = oneThread && (found.escape == `"` || found.escape == "")
	if oneThread {
		fixed += ", parallel = false"
	}
	if len(found.columns) == 1 {
		detected := ", escape = " + sqlutil.QuoteLiteral(found.escape)
		args = fixed + delimArg + formats
		if found.newLine == `\r\n` {
			detected += `, new_line = '\r\n'`
		}
		for _, delim := range delims {
			one := fixed + detected + ", delim = " + sqlutil.QuoteLiteral(delim) + ", auto_detect = false, header = false, columns = {'line': 'VARCHAR'}"
			rows, err := eng.ScalarInt64("SELECT count(*) FROM read_csv(" + one + ")")
			if err == nil && oneThread && !quotesClose(eng, one, rows) {
				err = fmt.Errorf("CSV Error on Line: %d", rows+1)
			}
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
		args += detected
		if found, err = sniffCSV(eng, args+startOfFile); err != nil {
			return "", csvError(err)
		}
	} else {
		args = fixed + ", delim = " + sqlutil.QuoteLiteral(found.delim) + formats
	}
	// The sniffer reads only the start of the file. Counting checks every row.
	rows, plain := countPlain(eng, fixed, found)
	if plain == nil {
		if rows, err = eng.ScalarInt64("SELECT count(*) FROM read_csv(" + found.read(fixed) + ")"); err != nil {
			return "", csvError(err)
		}
	}
	if oneThread && !quotesClose(eng, found.asText().read(fixed), rows) {
		return "", csvError(fmt.Errorf("a quote in row %d does not close", rows+1))
	}
	if plain == nil || slices.Contains(plain, false) {
		if err := csvTypes(eng, fixed, args, rows, plain, options["timestampformat"] != "", &found); err != nil {
			return "", csvError(err)
		}
	}
	if rows > 0 {
		warnDates(eng, file, fixed, found, options)
	}
	return found.read(fixed), nil
}

// csvFormat is how DuckDB reads a CSV file.
type csvFormat struct {
	delim, escape, newLine, header string
	columns                        []struct{ Name, Type string }
	dates                          string // the dateformat and timestampformat arguments, if any
}

// sniffCSV asks DuckDB to detect the format of a file. That takes about as long
// as reading 100,000 rows, and read_csv_auto does it in every statement.
func sniffCSV(eng *engine.Engine, args string) (f csvFormat, err error) {
	// The usual date format is left out: with it, DuckDB reads infinity as 1900-01-01.
	var columns string
	err = eng.QueryRow(`SELECT Delimiter, replace(Escape, '(empty)', ''), NewLineDelimiter, HasHeader::VARCHAR, to_json(Columns)::VARCHAR,
		coalesce(format(', dateformat = ''{}''', replace(nullif(DateFormat, '%Y-%m-%d'), '''', '''''')), '') ||
		coalesce(format(', timestampformat = ''{}''', replace(TimestampFormat, '''', '''''')), '')
		FROM sniff_csv(`+args+")", &f.delim, &f.escape, &f.newLine, &f.header, &columns, &f.dates)
	if err != nil {
		return f, err
	}
	return f, json.Unmarshal([]byte(columns), &f.columns)
}

// read returns read_csv arguments that leave DuckDB nothing to detect.
func (f csvFormat) read(fixed string) string {
	columns, types := make([]string, len(f.columns)), make([]string, len(f.columns))
	named := true
	for i, c := range f.columns {
		types[i] = sqlutil.QuoteLiteral(c.Type)
		columns[i] = sqlutil.QuoteLiteral(c.Name) + ": " + types[i]
		named = named && !strings.Contains(c.Name, "\x00")
	}
	schema := "auto_detect = false, columns = {" + strings.Join(columns, ", ") + "}"
	if !named { // SQL text cannot hold the name, so DuckDB has to detect it each time
		schema = "types = [" + strings.Join(types, ", ") + "]"
	}
	return fmt.Sprintf("%s, delim = %s, escape = %s, new_line = '%s', header = %s, %s%s",
		fixed, sqlutil.QuoteLiteral(f.delim), sqlutil.QuoteLiteral(f.escape), f.newLine, f.header, schema, f.dates)
}

// escapeIsUnused reports whether a small file has no quote and no backslash.
// DuckDB looks for an escape character only inside quotes, so every escape
// setting reads such a file alike, and it need not try each one. That is most of
// the time it takes to detect a format. One quote is enough to need the setting:
// "x" "y" is read as x y with some settings and fails with others.
func escapeIsUnused(file string) bool {
	info, err := os.Stat(file)
	if err != nil || info.Size() > 4<<20 || strings.HasSuffix(file, ".gz") || strings.HasSuffix(file, ".zst") {
		return false
	}
	text, err := os.ReadFile(file)
	packed := bytes.HasPrefix(text, []byte("\x1f\x8b")) // whatever its name
	return err == nil && !packed && !bytes.ContainsAny(text, "\"\\")
}

// plainValue has, for each type, a test that a value is written in the one plain
// way that DuckDB always takes for that type. Such a value is also kept exactly:
// numbers with a decimal point may have 15 digits, which is what a DOUBLE holds.
// TestPlainTypesMatchDuckDB checks these tests against DuckDB.
var plainValue = map[string]string{
	"BIGINT":    "TRY_CAST(%[1]s AS BIGINT)::VARCHAR = %[1]s",
	"DOUBLE":    `strlen(%[1]s) <= 16 AND regexp_full_match(%[1]s, '-?(0|[1-9][0-9]{0,14})(\.[0-9]+)?')`,
	"DATE":      "strlen(%[1]s) = 10 AND TRY_CAST(%[1]s AS DATE)::VARCHAR = %[1]s",
	"TIMESTAMP": "strlen(%[1]s) = 19 AND TRY_CAST(%[1]s AS TIMESTAMP)::VARCHAR = %[1]s",
	"BOOLEAN":   "%[1]s IN ('true', 'false')",
	"VARCHAR":   "strlen(%[1]s) >= 0", // always true, but reading a text that is not UTF-8 fails
}

// countPlain counts the rows and says which columns are plain: each value is empty
// or plain for the type that DuckDB found in the start of the file, and a text
// column has text near the start or is empty. If all are, DuckDB would find the
// same types in the whole file, and takes several times as long to do it. It
// returns nil if the first rows already are not plain or the scan fails.
func countPlain(eng *engine.Engine, fixed string, found csvFormat) (rows int64, plain []bool) {
	if len(found.columns) < 2 || found.dates != "" {
		return 0, nil
	}
	hasText, tests := make([]string, len(found.columns)), make([]string, len(found.columns))
	for i, c := range found.columns {
		if plainValue[c.Type] == "" {
			return 0, nil
		}
		name := sqlutil.QuoteIdent(c.Name)
		hasText[i] = "count(nullif(" + name + ", '')) > 0"
		tests[i] = "coalesce(bool_and(coalesce(" + fmt.Sprintf(plainValue[c.Type], name) + ", " + name + " IS NULL)), true)"
	}
	scan := func(from string, tests []string) (rows int64, results []bool) {
		var list string
		err := eng.QueryRow("SELECT count(*), to_json(["+strings.Join(tests, ", ")+"])::VARCHAR FROM "+from, &rows, &list)
		if err != nil || json.Unmarshal([]byte(list), &results) != nil {
			return 0, nil
		}
		return rows, results
	}
	file := "read_csv(" + found.asText().read(fixed) + ")"
	_, start := scan("(SELECT * FROM "+file+" LIMIT 2000)", append(hasText, tests...))
	if start == nil || slices.Contains(start[len(hasText):], false) {
		return 0, nil
	}
	for i, c := range found.columns {
		if c.Type == "VARCHAR" && !start[i] {
			tests[i] = "count(nullif(" + sqlutil.QuoteIdent(c.Name) + ", '')) = 0"
		}
	}
	return scan(file, tests)
}

// sampleRows is fewer rows than the sniffer reads with startOfFile.
const sampleRows = 20_000

// csvTypes sets the column types in found, chosen from the whole file. The
// delimiter and header stay as DuckDB finds them in the start of the file,
// because that is how the rows were checked. plain is from countPlain, and stated
// says that the pipeline gives the timestamp format.
func csvTypes(eng *engine.Engine, fixed, args string, rows int64, plain []bool, stated bool, found *csvFormat) error {
	sampled := found.columns
	if rows > sampleRows { // otherwise the sniffer has seen every row
		whole, err := sniffCSV(eng, args+wholeFile)
		// Fixing the header changes the types that DuckDB finds, so that is done only
		// if the whole file would move it.
		if err == nil && whole.header != found.header {
			whole, err = sniffCSV(eng, args+", header = "+found.header+wholeFile)
		}
		if err != nil {
			return err
		}
		found.columns, found.dates = whole.columns, whole.dates
	}
	if stated { // a value with a zone that is not in the format does not fit it
		return nil
	}
	// DuckDB can choose TIMESTAMP although a late value has a time zone, and drop the zone.
	asText := *found
	asText.columns = slices.Clone(found.columns)
	var times []int
	var zoned []string
	for i, c := range found.columns {
		if c.Type == "TIMESTAMP" {
			if i < len(plain) && plain[i] && sampled[i].Type == "TIMESTAMP" {
				continue // a plain timestamp has no zone
			}
			asText.columns[i].Type = "VARCHAR"
			times = append(times, i)
			zoned = append(zoned, fmt.Sprintf(`count(*) FILTER (
				WHERE regexp_matches(%[1]s, ':\d\d?(\.\d+)?\s*([+-]\d\d?(:?\d\d)*|[A-Za-z][A-Za-z/_]*)\s*$')
				AND NOT regexp_matches(%[1]s, '(?i)[ap]\.?m\.?\s*$')) > 0`, sqlutil.QuoteIdent(c.Name)))
		}
	}
	if len(times) == 0 {
		return nil
	}
	var result string
	if err := eng.QueryRow("SELECT to_json(["+strings.Join(zoned, ", ")+"])::VARCHAR FROM read_csv("+asText.read(fixed)+")", &result); err != nil {
		return err
	}
	var hasZone []bool
	if err := json.Unmarshal([]byte(result), &hasZone); err != nil {
		return err
	}
	for i, column := range times {
		if hasZone[i] {
			found.columns[column].Type = "VARCHAR"
		}
	}
	return nil
}

// warnDates logs a warning if no column was read with a stated format, or if DuckDB had
// to guess the order of day and month, or of day and a year of two digits: every value
// of the file also fits another order, and would give another date. DuckDB then reads
// 01/02/2024 as 1 February, and as 2 January once the file also has 01/13/2024. A file
// that settles the order nearly always does so in its first rows, and the queries stop
// at the first row they find.
func warnDates(eng *engine.Engine, file, fixed string, found csvFormat, options map[string]string) {
	var guessed []any // for the log; each to_keep and to_change is a line of YAML
	for _, kind := range [][2]string{{"DATE", "dateformat"}, {"TIMESTAMP", "timestampformat"}} {
		var names []string
		for _, c := range found.columns {
			if c.Type == kind[0] {
				names = append(names, sqlutil.QuoteIdent(c.Name))
			}
		}
		if stated := options[kind[1]]; stated != "" && len(names) == 0 {
			slog.Warn("no column was read with the format stated under options; check it against the file", "file", file, kind[1], stated)
		}
		_, format, _ := strings.Cut(found.dates, ", "+kind[1]+" = '")
		format, _, _ = strings.Cut(format, "'")
		if options[kind[1]] != "" || len(names) == 0 || len(format) < 8 || format[:2] == "%Y" {
			continue
		}
		sep, year, time := format[2:3], "%Y", format[8:]
		orders := []string{"%d" + sep + "%m" + sep + "%Y", "%m" + sep + "%d" + sep + "%Y"}
		if strings.Contains(format, "%y") { // then the year can be first too
			year = "%y"
			orders = append(orders, "%Y"+sep+"%m"+sep+"%d")
		}
		anyRow := func(test, other string) bool {
			tests := make([]string, len(names))
			for i, name := range names {
				tests[i] = fmt.Sprintf(test, name, sqlutil.QuoteLiteral(other), sqlutil.QuoteLiteral(format))
			}
			n, err := eng.ScalarInt64("SELECT count(*) FROM (SELECT 1 FROM read_csv(" + found.asText().read(fixed) + ") WHERE " +
				strings.Join(tests, " OR ") + " LIMIT 1)")
			return err == nil && n > 0
		}
		var others []any
		for _, order := range orders {
			other := strings.Replace(order, "%Y", year, 1) + time
			if other != format && !anyRow("%[1]s <> '' AND try_strptime(%[1]s, %[2]s) IS NULL", other) &&
				anyRow("try_strptime(%[1]s, %[2]s) <> try_strptime(%[1]s, %[3]s)", other) {
				others = append(others, "to_change", kind[1]+": '"+other+"'")
			}
		}
		if len(others) > 0 {
			guessed = append(guessed, "read", strings.Join(names, ", ")+" as "+format, "to_keep", kind[1]+": '"+format+"'")
			guessed = append(guessed, others...)
		}
	}
	if len(guessed) > 0 {
		slog.Warn("the dates in this file fit more than one order of day, month and year, so the order is a guess that can change with the next file; state it under options",
			append([]any{"file", file}, guessed...)...)
	}
}

// Watch is called before Register. The check it returns is for after the last read
// of the source. It fails if another program has replaced a CSV file in between:
// DuckDB is told the column names and the format, so it would put new columns under
// old names, or find no rows, without an error. The start of the file shows this.
// A file that has only grown passes, because its start is the same.
func Watch(s config.Source) (check func() error) {
	if s.Type != "csv" {
		return func() error { return nil }
	}
	before, _ := fileStart(s.Path) // Register reports a file that cannot be read
	return func() error {
		if now, err := fileStart(s.Path); err == nil && !bytes.HasPrefix(now, before) {
			return errChanged(s)
		}
		return nil
	}
}

func errChanged(s config.Source) error {
	return fmt.Errorf("source %q: %s changed during the run; run the pipeline again", s.Name, s.Path)
}

func fileStart(file string) ([]byte, error) {
	f, err := os.Open(file)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return io.ReadAll(io.LimitReader(f, 64<<10))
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
	first, last, err := readEnds(file, func([]byte) {})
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

// DuckDB splits a file between threads only above 8,000,000 bytes, unpacked.
var csvSplit int64 = 7 << 20

// quotedLineBreak reports whether a CSV file that DuckDB splits has a line break inside
// quotes. Such a file must be read on one thread. Otherwise each thread starts at a line
// that looks like a row, which can be inside a quoted value. Then the read fails, or a
// LIMIT ends it before DuckDB notices and it returns wrong rows without an error.
//
// It also fails if a gzip or zstd file is cut off or corrupt. DuckDB loads part of one.
func quotedLineBreak(file string) (found bool, err error) {
	f, err := os.Open(file)
	if err != nil {
		return false, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return false, err
	}
	var scan quoteScan
	buf := make([]byte, 1<<16)
	for first := true; ; first = false {
		n, err := f.Read(buf)
		if first && (bytes.HasPrefix(buf[:n], []byte("\x1f\x8b")) || strings.HasSuffix(file, ".zst")) {
			var size int64
			_, _, err := readEnds(file, func(text []byte) {
				size += int64(len(text))
				found = found || scan.lineBreak(text)
			})
			return found && size > csvSplit, err
		}
		if err != nil && err != io.EOF {
			return false, err
		}
		if err == io.EOF || info.Size() <= csvSplit {
			return false, nil
		}
		if scan.lineBreak(buf[:n]) {
			return true, nil
		}
	}
}

// quoteScan looks for a line that ends inside quotes. Nearly always that is a line with
// an odd number of quotes, and counting them is quick. A line that it misses is read as
// if there were none.
type quoteScan struct {
	newLine []byte
	open    bool // inside quotes
	last    byte
}

// lineBreak reads the next part of the file.
func (q *quoteScan) lineBreak(text []byte) bool {
	if q.newLine == nil {
		q.newLine = []byte{'\n'}
		if bytes.IndexByte(text, '\n') < 0 && bytes.IndexByte(text, '\r') >= 0 {
			q.newLine = []byte{'\r'}
		}
	}
	for first := true; ; first = false {
		line, rest, ended := bytes.Cut(text, q.newLine)
		if first || !ended || bytes.Count(line, []byte{'"'})%2 == 1 {
			q.follow(line)
		}
		if !ended {
			return false
		}
		if q.open {
			return true
		}
		q.last = '\n'
		text = rest
	}
}

func (q *quoteScan) follow(line []byte) {
	for len(line) > 0 {
		before, after, quote := bytes.Cut(line, []byte{'"'})
		if len(before) > 0 {
			q.last = before[len(before)-1]
		}
		if !quote {
			return
		}
		if q.open || q.last < '0' || q.last > '9' { // not 5" pipe, where the quote does not open a value
			q.open = !q.open
		}
		q.last = '"'
		line = after
	}
}

// quotesClose reports whether DuckDB read the whole file as rows on one thread. After
// a quote that does not close, it leaves out the rest without an error. If told to
// accept such a quote, it reads the rest as one more row.
func quotesClose(eng *engine.Engine, args string, rows int64) bool {
	all, err := eng.ScalarInt64("SELECT count(*) FROM read_csv(" + args + ", strict_mode = false, null_padding = true)")
	return err == nil && all == rows
}

// asText returns the format with every column as text.
func (f csvFormat) asText() csvFormat {
	f.columns = slices.Clone(f.columns)
	for i := range f.columns {
		f.columns[i].Type = "VARCHAR"
	}
	return f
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
// other values that way keeps its view. It reports whether it replaced the view.
func fixJSONTypes(eng *engine.Engine, name, path string) (fixed bool, err error) {
	// duckdb_columns() asks every attached database for its tables. That can be slow
	// or fail, so a JSON source listed after a Postgres one also keeps its view.
	// DESCRIBE would not ask them, but it detects the types again.
	databases, err := eng.ScalarInt64("SELECT count(*) FROM duckdb_databases() WHERE NOT internal")
	if err != nil || databases > 1 {
		return false, err
	}
	found, err := eng.ScalarString("SELECT to_json(list({'Name': column_name, 'Type': data_type} ORDER BY column_index))::VARCHAR " +
		"FROM duckdb_columns() WHERE NOT internal AND database_name = current_database() AND schema_name = 'main' AND table_name = " + sqlutil.QuoteLiteral(name))
	if err != nil {
		return false, err
	}
	var columns []struct{ Name, Type string }
	if err := json.Unmarshal([]byte(found), &columns); err != nil {
		return false, err
	}
	if len(columns) == 1 && columns[0].Name == "json" { // the rows may not be objects
		return false, nil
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
			return false, nil
		}
		field := sqlutil.QuoteLiteral(c.Name) + ": "
		types = append(types, field+sqlutil.QuoteLiteral(c.Type))
		if iso := isoValue[c.Type]; iso != "" {
			texts = append(texts, field+"'VARCHAR'")
			odd += " OR NOT regexp_full_match(" + sqlutil.QuoteIdent(c.Name) + ", '" + iso + "')"
		} else if strings.Contains(c.Type, "DATE") || strings.Contains(c.Type, "TIMESTAMP") { // inside another type
			return false, nil
		}
	}
	read := func(columns []string) string {
		return "read_json_auto(" + path + ", records = true, columns = {" + strings.Join(columns, ", ") + "})"
	}
	if len(texts) > 0 {
		odds, err := eng.ScalarInt64("SELECT count(*) FROM (SELECT 1 FROM " + read(texts) + " WHERE " + odd + " LIMIT 1)")
		if err != nil || odds > 0 {
			return false, nil // the view reports the error if the transform uses these columns
		}
	}
	// This fails if a type has a key with no name, which DuckDB prints without quotes.
	// The first view is then still there.
	return eng.CreateView(name, "SELECT * FROM "+read(types)) == nil, nil
}

// readEnds reads a whole file, unpacking gzip and zstd, and returns its first and
// last bytes that are not space, or 0. It fails if packed data is cut off or corrupt.
func readEnds(file string, each func([]byte)) (first, last byte, err error) {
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
		each(buf[:n])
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
	dsn, err := expandDSN(s)
	if err != nil {
		return err
	}
	conn, passwords, err := splitDSN(dsn)
	if err != nil {
		return fmt.Errorf("source %q: postgres connection failed: %w", s.Name, err)
	}
	conn = silentServer(conn) + conn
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
		return "", fmt.Errorf("source %q: %w", s.Name, err)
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
