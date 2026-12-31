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

// jsonDates returns the read_json_auto arguments that give the dates of a file one
// format: the one stated under options, or else the first that gives every column the
// type that DuckDB finds without it. DuckDB reads the file again to detect the types for
// each format, but only if the file has dates such as 01-02-2024.
func jsonDates(eng *engine.Engine, file, path string, found dashDates, options map[string]string) (args string, err error) {
	types := func(args string) string {
		t, err := eng.ScalarString("SELECT string_agg(column_type, ',') FROM (DESCRIBE FROM read_json_auto(" + path + wholeFile + args + "))")
		if err != nil {
			return err.Error()
		}
		return t
	}
	var guessed []any
	for _, kind := range [][2]string{{"DATE", "dateformat"}, {"TIMESTAMP", "timestampformat"}} {
		if stated, ok := options[kind[1]]; ok {
			arg, err := checkFormat(eng, kind[1], stated)
			if err != nil {
				return "", err
			}
			args += arg
			if !strings.Contains(types(args), kind[0]) {
				warnUnused(file, kind[1], stated)
			}
			continue
		}
		short, long := found[kind[0]+"%y"], found[kind[0]+"%Y"]
		if !short && !long {
			continue
		}
		detected := types(args)
		if !strings.Contains(detected, kind[0]) {
			continue
		}
		option := ", " + kind[1] + " = "
		// more also accepts a format that turns text into dates and keeps all other types.
		fits := func(format string, more bool) bool {
			read := args + option + sqlutil.QuoteLiteral(format)
			before, now := strings.Split(detected, ","), strings.Split(types(read), ",")
			if len(now) != len(before) {
				return false
			}
			for i := range now {
				if now[i] != before[i] && !(more && strings.Contains(before[i], "VARCHAR")) {
					return false
				}
			}
			if !short || strings.Contains(format, "%y") {
				return true
			}
			// %Y reads 24 as the year 24.
			n, err := eng.ScalarInt64("SELECT count(*) FROM (SELECT 1 FROM read_json_auto(" + path + wholeFile + read +
				`) AS _waddler_row WHERE regexp_matches(to_json(_waddler_row)::VARCHAR, '"00\d\d-\d\d-\d\d') LIMIT 1)`)
			return err == nil && n == 0
		}
		if kind[0] == "DATE" && fits("%Y-%m-%d", false) {
			continue // what looks like another date is in a column of other texts
		}
		var fit []string
		for _, format := range jsonFormats[kind[0]] {
			if !(short && strings.Contains(format, "%y") || long && strings.Contains(format, "%Y")) {
				continue
			}
			if fits(format, len(fit) > 0) { // the first is used, and the others are only reported
				fit = append(fit, format)
			}
		}
		if len(fit) == 0 {
			slog.Warn("the dates in this file have more than one format, so DuckDB can read 01-02-2024 as 1 February and 01-13-2024 as 13 January; state one under options, and convert the others in the transform",
				"file", file, "option", kind[1])
			continue
		}
		args += option + sqlutil.QuoteLiteral(fit[0])
		if len(fit) > 1 {
			guessed = append(guessed, "read", fit[0], "to_keep", kind[1]+": '"+fit[0]+"'")
			for _, format := range fit[1:] {
				guessed = append(guessed, "to_change", kind[1]+": '"+format+"'")
			}
		}
	}
	warnGuessed(file, guessed)
	return args, nil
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
