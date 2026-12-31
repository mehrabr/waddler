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
	"strconv"
	"strings"

	"github.com/mehrabr/waddler/internal/engine"
	"github.com/mehrabr/waddler/internal/sqlutil"
)

// checkJSON fails on a blank file, and on an array without its closing bracket:
// DuckDB loads one that is cut off after a comma. It also looks for dates such as
// 01-02-2024 on the way.
func checkJSON(file string) (dashDates, error) {
	found := dashDates{}
	var end []byte // of the part before, for a date that lies in both
	first, last, err := readEnds(file, func(text []byte) {
		end = append(end, text[:min(len(text), dateWidth)]...)
		found.look(end)
		found.look(text)
		if len(text) >= dateWidth {
			end = text
		}
		end = append([]byte(nil), end[max(0, len(end)-dateWidth):]...)
	})
	switch {
	case err != nil:
		return nil, err
	case first == 0:
		return nil, errEmpty
	case first == '[' && last != ']':
		return nil, errors.New("the JSON array has no closing ]; the file may be cut off")
	}
	return found, nil
}

// dashDates has DATE or TIMESTAMP, and after it %y or %Y for a year of two digits or of
// more, if the file has a text such as 01-02-24 (DATE%y) or 01-02-2024 03:04:05.
type dashDates map[string]bool

// dateWidth is more than the part of a text that dashDate needs.
const dateWidth = 24

var dashDate = regexp.MustCompile(`^"\s*\d\d?-\d\d?-(\d+)(?:\s|\\[nrt])*("|[ T]\d\d?:)`)

func (d dashDates) look(text []byte) {
	for at := 0; ; at++ {
		next := bytes.IndexByte(text[at:], '-')
		if next < 0 {
			return
		}
		at += next
		start := at - 1 // of the one or two digits. This must be quick: 2024-01-02 also gets here
		for start >= 0 && start > at-3 && '0' <= text[start] && text[start] <= '9' {
			start--
		}
		for start >= 0 && text[start] == ' ' {
			start--
		}
		if start < 0 || text[start] != '"' {
			continue
		}
		if m := dashDate.FindSubmatch(text[start:min(len(text), start+dateWidth)]); m != nil {
			kind := "DATE"
			if m[2][0] != '"' {
				kind = "TIMESTAMP"
			}
			if len(m[1]) > 2 {
				d[kind+"%Y"] = true
			} else {
				d[kind+"%y"] = true
			}
		}
	}
}

// jsonFormats has the formats that DuckDB detects in JSON, apart from those that start
// with a year of four digits. It tries them on each value in this order. So in one column
// it can read 01-02-2024 with the day first and 01-13-2024 with the month first. The last
// two of each kind of time are not in DuckDB's list. They only show that a time is unclear.
var jsonFormats = map[string][]string{
	"DATE": {"%y-%m-%d", "%d-%m-%y", "%d-%m-%Y", "%m-%d-%y", "%m-%d-%Y"},
	"TIMESTAMP": {"%y-%m-%d %H:%M:%S", "%d-%m-%y %H:%M:%S", "%d-%m-%Y %H:%M:%S",
		"%m-%d-%y %I:%M:%S %p", "%m-%d-%Y %I:%M:%S %p",
		"%m-%d-%y %H:%M:%S", "%m-%d-%Y %H:%M:%S", "%d-%m-%y %I:%M:%S %p", "%d-%m-%Y %I:%M:%S %p"},
}

// statedFormats returns the read_json_auto arguments for the formats under options.
func statedFormats(eng *engine.Engine, options map[string]string) (args string, err error) {
	for _, option := range []string{"dateformat", "timestampformat"} {
		if stated, ok := options[option]; ok {
			arg, err := checkFormat(eng, option, stated)
			if err != nil {
				return "", err
			}
			args += arg
		}
	}
	return args, nil
}

type column struct{ Name, Type string }

// jsonDates returns more arguments, which give the dates of the file one format: the
// first that gives every column the type it has now, in columns. stated has the
// arguments for the formats under options. It warns if another format also does, if
// none does, and if a stated format is not used.
func jsonDates(eng *engine.Engine, file, path, stated string, columns []column, found dashDates, options map[string]string) (dates string) {
	var guessed []any
	for _, kind := range [][2]string{{"DATE", "dateformat"}, {"TIMESTAMP", "timestampformat"}} {
		var names []string
		inside := false // another type, such as a list of dates
		for _, c := range columns {
			if c.Type == kind[0] {
				names = append(names, c.Name)
			} else if strings.Contains(c.Type, kind[0]) {
				inside = true
			}
		}
		if format, ok := options[kind[1]]; ok {
			if len(names) == 0 && !inside {
				warnUnused(file, kind[1], format)
			}
			continue
		}
		short, long := found[kind[0]+"%y"], found[kind[0]+"%Y"]
		if !short && !long || len(names) == 0 && !inside {
			continue
		}
		var formats []string
		for _, format := range jsonFormats[kind[0]] {
			if short && strings.Contains(format, "%y") || long && strings.Contains(format, "%Y") {
				formats = append(formats, format)
			}
		}
		var fit []string
		dashes, ok := false, false
		if !inside {
			fit, dashes, ok = fitColumns(eng, path, names, formats, short)
		}
		if !ok {
			fit, dashes = fitTypes(eng, path+wholeFile+stated+dates, kind, columns, formats, short)
		}
		if !dashes {
			continue // what looks like such a date is in a column of other texts
		}
		if len(fit) == 0 {
			slog.Warn("the dates in this file have more than one format, so DuckDB can read 01-02-2024 as 1 February and 01-13-2024 as 13 January; state one under options, and convert the others in the transform",
				"file", file, "option", kind[1])
			continue
		}
		dates += ", " + kind[1] + " = " + sqlutil.QuoteLiteral(fit[0])
		if len(fit) > 1 {
			guessed = append(guessed, "read", fit[0], "to_keep", kind[1]+": '"+fit[0]+"'")
			for _, format := range fit[1:] {
				guessed = append(guessed, "to_change", kind[1]+": '"+format+"'")
			}
		}
	}
	warnGuessed(file, guessed)
	return dates
}

// fitColumns returns the formats that fit every value of the named columns, and whether
// there is a value such as 01-02-2024. DuckDB reads the file once for this, with the
// columns as text, and keeps each different text. ok is false if it does not find a
// column that way: it renames some keys.
func fitColumns(eng *engine.Engine, path string, names, formats []string, short bool) (fit []string, dashes, ok bool) {
	var types, texts []string
	for i, name := range names {
		types = append(types, sqlutil.QuoteLiteral(name)+": 'VARCHAR'")
		texts = append(texts, fmt.Sprintf("{'c': %d, 'v': %s}", i, sqlutil.QuoteIdent(name)))
	}
	// DISTINCT stands outside, because beside unnest it loses rows.
	defer func() { _ = eng.Exec("DROP TABLE IF EXISTS temp._waddler_dates") }()
	if err := eng.Exec("CREATE OR REPLACE TEMP TABLE _waddler_dates AS SELECT DISTINCT * FROM (SELECT unnest([" + strings.Join(texts, ", ") +
		"], recursive := true) FROM read_json_auto(" + path + ", records = true, columns = {" + strings.Join(types, ", ") + "}))"); err != nil {
		return nil, false, false
	}
	if err := eng.QueryRow(fmt.Sprintf(`SELECT count(DISTINCT c) = %d, coalesce(bool_or(regexp_matches(v, '^\s*\d\d?-')), false)
		FROM temp._waddler_dates WHERE v IS NOT NULL`, len(names)), &ok, &dashes); err != nil || !ok || !dashes {
		return nil, dashes, err == nil && ok
	}
	for _, format := range formats {
		parsed := "try_strptime(v, " + sqlutil.QuoteLiteral(format) + ")"
		odd := parsed + " IS NULL"
		if short { // %Y reads 24 as the year 24
			odd = "coalesce(year(" + parsed + ") < 100, true)"
		}
		n, err := eng.ScalarInt64("SELECT count(*) FROM (SELECT 1 FROM temp._waddler_dates WHERE v IS NOT NULL AND " + odd + " LIMIT 1)")
		if err == nil && n == 0 {
			fit = append(fit, format)
		}
	}
	return fit, true, true
}

// fitTypes is fitColumns for a file with dates inside other types. DuckDB detects the
// types of the whole file again for each format, which takes much longer.
func fitTypes(eng *engine.Engine, args string, kind [2]string, columns []column, formats []string, short bool) (fit []string, dashes bool) {
	// more also accepts a format that turns text into dates and keeps all other types.
	fits := func(format string, more bool) bool {
		read := "read_json_auto(" + args + ", " + kind[1] + " = " + sqlutil.QuoteLiteral(format) + ")"
		found, err := eng.ScalarString("SELECT to_json(list(column_type))::VARCHAR FROM (DESCRIBE FROM " + read + ")")
		var types []string
		if err != nil || json.Unmarshal([]byte(found), &types) != nil || len(types) != len(columns) {
			return false
		}
		for i, c := range columns {
			if types[i] != c.Type && (!more || strings.Contains(c.Type, kind[0]) || !strings.Contains(c.Type, "VARCHAR")) {
				return false
			}
		}
		if !short || strings.Contains(format, "%y") {
			return true
		}
		// %Y reads 24 as the year 24.
		n, err := eng.ScalarInt64("SELECT count(*) FROM (SELECT 1 FROM " + read +
			` AS _waddler_row WHERE regexp_matches(to_json(_waddler_row)::VARCHAR, '"00\d\d-\d\d-\d\d') LIMIT 1)`)
		return err == nil && n == 0
	}
	if kind[0] == "DATE" && fits("%Y-%m-%d", false) {
		return nil, false
	}
	for _, format := range formats {
		if fits(format, len(fit) > 0) { // the first is used, and the others are only reported
			fit = append(fit, format)
		}
	}
	return fit, true
}

// isoValue is the text of a date or time that DuckDB reads alike with and without
// detection. Others differ: a time zone is dropped, and 24-01-02 is in the year 24.
var isoValue = map[string]string{
	"DATE":      `\d{4}-\d\d-\d\d`,
	"TIMESTAMP": `\d{4}-\d\d-\d\d[ T]\d\d:\d\d:\d\d(\.\d{1,6})?Z?`,
}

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

// otherDatabases reports whether a database is attached, as for a Postgres source.
func otherDatabases(eng *engine.Engine) (bool, error) {
	databases, err := eng.ScalarInt64("SELECT count(*) FROM duckdb_databases() WHERE NOT internal")
	return databases > 1, err
}

// viewColumns returns the columns of the view name.
func viewColumns(eng *engine.Engine, name string) (columns []column, err error) {
	attached, err := otherDatabases(eng)
	if err != nil {
		return nil, err
	}
	query := "SELECT to_json(list({'Name': column_name, 'Type': data_type} ORDER BY column_index))::VARCHAR " +
		"FROM duckdb_columns() WHERE NOT internal AND database_name = current_database() AND schema_name = 'main' AND table_name = " + sqlutil.QuoteLiteral(name)
	// duckdb_columns() asks every attached database for its tables. That can be slow
	// or fail. DESCRIBE does not ask them, but it detects the types again.
	if attached {
		query = "SELECT to_json(list({'Name': column_name, 'Type': column_type}))::VARCHAR FROM (DESCRIBE " + sqlutil.QuoteIdent(name) + ")"
	}
	found, err := eng.ScalarString(query)
	if err != nil {
		return nil, err
	}
	return columns, json.Unmarshal([]byte(found), &columns)
}

// fixJSONTypes replaces the view name of the JSON file path with one that has the
// same columns and types written out. DuckDB would read the whole file to detect
// them again each time the view is used, and that is slow. A file that could give
// other values that way keeps its view. formats has the arguments for the formats of
// dates, if any. It reports whether it replaced the view.
func fixJSONTypes(eng *engine.Engine, name, path, formats string, columns []column) (fixed bool, err error) {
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
		if option := map[string]string{"DATE": ", dateformat", "TIMESTAMP": ", timestampformat"}[c.Type]; option != "" && strings.Contains(formats, option) {
			continue // a format reads the same dates with and without detection
		}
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
	return eng.CreateView(name, "SELECT * FROM "+strings.TrimSuffix(read(types), ")")+formats+")") == nil, nil
}
