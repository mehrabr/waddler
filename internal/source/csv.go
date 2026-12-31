package source

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/mehrabr/waddler/internal/engine"
	"github.com/mehrabr/waddler/internal/sqlutil"
)

// startOfFile is DuckDB's default. It is always given, because csvTypes relies on it.
const startOfFile = ", sample_size = 20480"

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
			warnUnused(file, kind[1], stated)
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
	warnGuessed(file, guessed)
}

func warnUnused(file, option, format string) {
	slog.Warn("no column was read with the format stated under options; check it against the file", "file", file, option, format)
}

func warnGuessed(file string, guessed []any) {
	if len(guessed) > 0 {
		slog.Warn("the dates in this file fit more than one order of day, month and year, so the order is a guess that can change with the next file; state it under options",
			append([]any{"file", file}, guessed...)...)
	}
}

// csvError swaps DuckDB's list of settings, which a pipeline cannot use, for those it can.
func csvError(err error) error {
	reason, _, _ := strings.Cut(err.Error(), "\nThe search space")
	reason, _, _ = strings.Cut(reason, "\nPossible")
	reason, _, _ = strings.Cut(reason, "\n\nLINE 1")
	return fmt.Errorf("%s\n%s", reason, csvHint)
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
