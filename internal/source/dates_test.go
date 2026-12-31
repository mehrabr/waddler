package source_test

import (
	"bytes"
	"compress/gzip"
	"fmt"
	"log/slog"
	"regexp"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// readWithLog is readFile that also returns what was logged.
func readWithLog(t *testing.T, name, content string, options map[string]string) (rows, logged string) {
	t.Helper()
	var log bytes.Buffer
	before := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&log, nil)))
	defer slog.SetDefault(before)
	kind := "csv"
	if strings.Contains(name, ".json") {
		kind = "json"
	}
	rows, err := readFile(t, kind, name, content, options)
	if err != nil {
		t.Fatal(err)
	}
	return rows, log.String()
}

func gzipped(t *testing.T, content string) string {
	t.Helper()
	var packed bytes.Buffer
	w := gzip.NewWriter(&packed)
	if _, err := w.Write([]byte(content)); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return packed.String()
}

// DuckDB picks an order when a file fits several, and nothing in the file shows it.
func TestCSV_WarnsOnGuessedDateOrder(t *testing.T) {
	for name, c := range map[string]struct {
		content, want string
		warning       []string // parts of the one warning, or none
	}{
		"day first":           {"i,day\n1,01/02/2024\n", "i,day: 1,2024-02-01", []string{`in.csv`, `"day" as %d/%m/%Y`, `to_keep="dateformat: '%d/%m/%Y'"`, `to_change="dateformat: '%m/%d/%Y'"`}},
		"dots":                {"i,day\n1,1.2.2024\n", "i,day: 1,2024-02-01", []string{`"day" as %d.%m.%Y`, `'%m.%d.%Y'`}},
		"empty value":         {"i,day\n1,01-02-2024\n2,\n", "i,day: 1,2024-02-01 / 2,NULL", []string{`"day" as %d-%m-%Y`}},
		"one column":          {"day\n01/02/2024\n", "day: 2024-02-01", []string{`"day" as %d/%m/%Y`}},
		"two columns":         {"a,b\n01/02/2024,03/04/2024\n", "a,b: 2024-02-01,2024-04-03", []string{`"a", "b" as %d/%m/%Y`}},
		"year of two digits":  {"i,day\n1,01/02/24\n", "i,day: 1,2001-02-24", []string{`"day" as %y/%m/%d`, `to_change="dateformat: '%d/%m/%y'" to_change="dateformat: '%m/%d/%y'"`}},
		"time":                {"i,at\n1,01/02/2024 03:04:05\n", "i,at: 1,2024-02-01 03:04:05", []string{`"at" as %d/%m/%Y %H:%M:%S`, `timestampformat: '%m/%d/%Y %H:%M:%S'"`}},
		"AM and PM":           {"i,at\n1,01/02/2024 03:04:05 PM\n", "i,at: 1,2024-01-02 15:04:05", []string{`"at" as %m/%d/%Y %I:%M:%S %p`}},
		"date and time":       {"day;at\n01/02/2024;01/02/2024 03:04:05\n", "day,at: 2024-02-01,2024-02-01 03:04:05", []string{`read=""day" as %d/%m/%Y"`, `read=""at" as %d/%m/%Y %H:%M:%S"`}},
		"only the date shows": {"day;at\n01/13/2024;01/02/2024 03:04:05\n", "day,at: 2024-01-13,2024-02-01 03:04:05", []string{`read=""at" as`}},

		"month first shows":        {"i,day\n1,01/02/2024\n2,01/13/2024\n", "i,day: 1,2024-01-02 / 2,2024-01-13", nil},
		"day first shows":          {"i,day\n1,01/02/2024\n2,13/01/2024\n", "i,day: 1,2024-02-01 / 2,2024-01-13", nil},
		"another column shows":     {"a,b\n01/13/2024,01/02/2024\n", "a,b: 2024-01-13,2024-01-02", nil},
		"alike in both orders":     {"i,day\n1,05/05/2024\n", "i,day: 1,2024-05-05", nil},
		"year first":               {"i,day\n1,2024/01/02\n", "i,day: 1,2024-01-02", nil},
		"ISO":                      {"i,day,at\n1,2024-01-02,2024-01-02 03:04:05\n", "i,day,at: 1,2024-01-02,2024-01-02 03:04:05", nil},
		"text with a date in it":   {"i,day\n1,01/02/2024\n2,n/a\n", "i,day: 1,01/02/2024 / 2,n/a", nil},
		"last day over 12 as time": {"i,at\n1,01/02/2024 03:04:05\n2,13/02/2024 03:04:05\n", "i,at: 1,2024-02-01 03:04:05 / 2,2024-02-13 03:04:05", nil},
	} {
		t.Run(name, func(t *testing.T) {
			got, logged := readWithLog(t, "in.csv", c.content, nil)
			logged = strings.ReplaceAll(logged, `\"`, `"`) // around column names
			if got != c.want {
				t.Errorf("got %q, want %q", got, c.want)
			}
			if n := strings.Count(logged, "level=WARN"); n != min(1, len(c.warning)) {
				t.Errorf("%d warnings: %s", n, logged)
			}
			for _, part := range c.warning {
				if !strings.Contains(logged, part) {
					t.Errorf("the warning does not have %s: %s", part, logged)
				}
			}
		})
	}
}

// The last row alone can settle the order, past the rows that DuckDB samples.
func TestCSV_WarnsOnGuessedDateOrder_LongFile(t *testing.T) {
	start := "i,day\n" + strings.Repeat("1,01/02/2024\n", 30_000)
	for last, c := range map[string]struct {
		first string
		warns bool
	}{"03/04/2024": {"2024-02-01", true}, "13/04/2024": {"2024-02-01", false}, "04/13/2024": {"01/02/2024", false}} { // DuckDB reads the last as text
		for name, content := range map[string]string{"in.csv": start + "2," + last + "\n", "in.csv.gz": gzipped(t, start+"2,"+last+"\n")} {
			got, logged := readWithLog(t, name, content, nil)
			if !strings.HasPrefix(got, "i,day: 1,"+c.first+" / ") || strings.Contains(logged, "WARN") != c.warns {
				t.Errorf("%s, last value %s: got %.30q and log %q", name, last, got, logged)
			}
		}
	}
}

func TestCSV_StatedDateFormat(t *testing.T) {
	us := map[string]string{"dateformat": "%m/%d/%Y"}
	usTime := map[string]string{"timestampformat": "%m/%d/%Y %H:%M:%S"}
	for name, c := range map[string]struct {
		content, want string
		options       map[string]string
	}{
		"date":              {"i,day\n1,01/02/2024\n", "i,day: 1,2024-01-02", us},
		"one column":        {"day\n01/02/2024\n", "day: 2024-01-02", us},
		"no fit is text":    {"i,day\n1,13/02/2024\n", "i,day: 1,13/02/2024", us},
		"unused, plain":     {"i,x\n1,a\n", "i,x: 1,a", map[string]string{"dateformat": "%Y-%m-%d"}},
		"unused, ISO":       {"i,day\n1,2024-01-02\n", "i,day: 1,2024-01-02 00:00:00", us},
		"unused, date only": {"i,day\n1,2024-01-02\n", "i,day: 1,2024-01-02", usTime},
		"header only":       {"i,day\n", "i,day: ", us},
		"no dates":          {"i,x\n1,1.5\n", "i,x: 1,1.5", us},
		"year last, short":  {"i,day\n1,01/02/24\n", "i,day: 1,2024-01-02", map[string]string{"dateformat": "%m/%d/%y"}},
		"month name":        {"i,day\n1,02-Jan-2024\n", "i,day: 1,2024-01-02", map[string]string{"dateformat": "%d-%b-%Y"}},
		"quote in format":   {"i,day\n1,01'02'2024\n", "i,day: 1,2024-01-02", map[string]string{"dateformat": "%m'%d'%Y"}},
		"ISO":               {"i,day,x\n1,2024-01-02,01/02/2024\n", "i,day,x: 1,2024-01-02,01/02/2024", map[string]string{"dateformat": "%Y-%m-%d"}},
		"with skip, delim":  {"title\ni;day\n1;01/02/2024\n", "i,day: 1,2024-01-02", map[string]string{"dateformat": "%m/%d/%Y", "skip": "1", "delim": ";"}},
		"time":              {"i,at\n1,01/02/2024 03:04:05\n2,01/13/2024 03:04:05\n", "i,at: 1,2024-01-02 03:04:05 / 2,2024-01-13 03:04:05", usTime},
		"time, no seconds":  {"i,at\n1,01/02/2024 03:04 PM\n", "i,at: 1,2024-01-02 15:04:00", map[string]string{"timestampformat": "%m/%d/%Y %I:%M %p"}},
		"time, named zone":  {"i,at\n1,01/02/2024 03:04:05 UTC\n", "i,at: 1,2024-01-02 03:04:05", map[string]string{"timestampformat": "%m/%d/%Y %H:%M:%S UTC"}},
		"time, other zone":  {"i,at\n1,01/02/2024 03:04:05\n2,01/02/2024 03:04:05 PST\n", "i,at: 1,01/02/2024 03:04:05 / 2,01/02/2024 03:04:05 PST", usTime},
		"time, zone offset": {"i,at\n1,01/02/2024 03:04 +0200\n", "i,at: 1,2024-01-02 01:04:00", map[string]string{"timestampformat": "%m/%d/%Y %H:%M %z"}},
		"date and time": {"day,at\n01/02/2024,01/02/2024 03:04:05\n", "day,at: 2024-01-02,2024-01-02 03:04:05",
			map[string]string{"dateformat": "%m/%d/%Y", "timestampformat": "%m/%d/%Y %H:%M:%S"}},
	} {
		t.Run(name, func(t *testing.T) {
			got, logged := readWithLog(t, "in.csv", c.content, c.options)
			unused := strings.HasPrefix(name, "no ") || strings.HasPrefix(name, "unused") || name == "time, other zone"
			if got != c.want || strings.Count(logged, "WARN") != map[bool]int{true: 1}[unused] || strings.Contains(logged, "no column was read with") != unused {
				t.Errorf("got %q, want %q; log %q", got, c.want, logged)
			}
		})
	}

	// Past the sample, in a gzip file, and on one thread because of the line break in quotes.
	long := "i,day,note\n" + strings.Repeat("1,01/02/2024,x\n", 30_000)
	big := long + strings.Repeat("1,01/02/2024,\"x\n"+strings.Repeat("y", 500)+"\"\n", 16_000)
	for name, c := range map[string]struct {
		content string
		rows    int
	}{"long.csv": {long, 30_000}, "long.csv.gz": {gzipped(t, long), 30_000}, "one-thread.csv": {big, 46_000}} {
		got, logged := readWithLog(t, name, c.content, us)
		if strings.Count(got, "1,2024-01-02,x") != c.rows || strings.Contains(logged, "WARN") {
			t.Errorf("%s: %d of %d rows are 2 January; log %q", name, strings.Count(got, "1,2024-01-02,x"), c.rows, logged)
		}
	}

	if got, _ := readWithLog(t, "late.csv", long+"2,01/13/2024,x\n", us); !strings.HasSuffix(got, " / 2,2024-01-13,x") {
		t.Errorf("a late 13 January: %q", got[len(got)-40:])
	}

	// A date format says nothing about times.
	if _, logged := readWithLog(t, "in.csv", "day,at\n01/02/2024,01/02/2024 03:04:05\n", us); !strings.Contains(logged, `read="\"at\" as`) {
		t.Errorf("no warning for the time: %q", logged)
	}
}

var suggestion = regexp.MustCompile(`to_(?:keep|change)="([^"]*)"`)

// Each line that the warning suggests goes into the YAML as it is printed. to_keep must
// then give the values that the file has without it, and to_change other dates.
func TestCSV_SuggestedDateFormatsWork(t *testing.T) {
	for content, want := range map[string][]string{
		"i,day\n1,01/02/2024\n":     {"2024-02-01", "2024-01-02"},
		"i,day\n1,13/02/24\n":       {"2013-02-24", "2024-02-13"}, // 13 is no month
		"i,day\n1,01/02/24\n":       {"2001-02-24", "2024-02-01", "2024-01-02"},
		"i,day\n1,01/02/34\n":       {"2034-02-01", "2034-01-02"}, // 34 is no day
		"i,at\n1,1.2.24 03:04:05\n": {"2024-02-01 03:04:05", "2024-01-02 03:04:05", "2001-02-24 03:04:05"},
		"day,at\n01/02/2024,03/04/2024 05:06:07\n": {
			"2024-02-01,2024-04-03 05:06:07", "2024-01-02,2024-04-03 05:06:07",
			"2024-02-01,2024-04-03 05:06:07", "2024-02-01,2024-03-04 05:06:07"},
	} {
		guess, logged := readWithLog(t, "in.csv", content, nil)
		if !strings.HasSuffix(guess, want[0]) {
			t.Errorf("%q: got %q, want %s", content, guess, want[0])
		}
		found := suggestion.FindAllStringSubmatch(logged, -1)
		if len(found) != len(want) {
			t.Errorf("%q: %d suggestions, want %d: %s", content, len(found), len(want), logged)
			continue
		}
		for i, line := range found {
			var s struct{ Options map[string]string }
			if err := yaml.Unmarshal([]byte("options:\n  "+line[1]+"\n"), &s); err != nil {
				t.Errorf("%s: %v", line[1], err)
				continue
			}
			if got, _ := readWithLog(t, "in.csv", content, s.Options); !strings.HasSuffix(got, want[i]) {
				t.Errorf("%q with %s: got %q, want %s", content, line[1], got, want[i])
			}
		}
	}
}

func TestCSV_RefusesBadDateFormat(t *testing.T) {
	for option, formats := range map[string][]string{
		"dateformat":      {"", "MM/DD/YYYY", "%m/%d", "%m/%Y", "%%d/%m/%Y", "%d/%m/%Y %H:%M", "%d/%m/%Y %q", "%d/%m/%Y%"},
		"timestampformat": {"", "%m/%d/%Y", "%H:%M:%S", "%d/%m/%Y %H:%M %q"},
	} {
		for _, format := range formats {
			_, err := readFile(t, "csv", "in.csv", "i,day\n1,01/02/2024\n", map[string]string{option: format})
			if err == nil || !strings.Contains(err.Error(), fmt.Sprintf("option %s must have a day, month and year", option)) || !strings.Contains(err.Error(), fmt.Sprintf("not %q", format)) {
				t.Errorf("%s %q: %v", option, format, err)
			}
		}
	}
}
