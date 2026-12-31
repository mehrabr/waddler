package source

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"regexp"
	"strconv"
	"strings"

	"github.com/mehrabr/waddler/internal/engine"
	"github.com/mehrabr/waddler/internal/sqlutil"
)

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
