package source_test

import (
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// DuckDB tries each format on each value, so one column could have two orders.
func TestJSON_OneDateOrder(t *testing.T) {
	const guess, mixed = "order is a guess", "more than one format"
	for name, c := range map[string]struct{ content, want, warning string }{
		"month first":              {`{"d":"01-02-2024"}` + "\n" + `{"d":"01-13-2024"}`, "d: 2024-01-02 / 2024-01-13", ""},
		"month first, other rows":  {`{"d":"01-13-2024"}` + "\n" + `{"d":"01-02-2024"}`, "d: 2024-01-13 / 2024-01-02", ""},
		"day first":                {`{"d":"01-02-2024"}` + "\n" + `{"d":"13-02-2024"}`, "d: 2024-02-01 / 2024-02-13", ""},
		"year of two digits":       {`{"d":"01-02-24"}` + "\n" + `{"d":"01-13-24"}`, "d: 2024-01-02 / 2024-01-13", ""},
		"AM and PM":                {`{"t":"01-02-24 03:04:05 PM"}` + "\n" + `{"t":"01-13-24 03:04:05 PM"}`, "t: 2024-01-02 15:04:05 / 2024-01-13 15:04:05", ""},
		"in a list":                {`{"d":["01-02-2024","01-13-2024"]}`, "d: [2024-01-02, 2024-01-13]", ""},
		"in an object":             {`{"o":{"d":"01-02-2024"}}` + "\n" + `{"o":{"d":"01-13-2024"}}`, "o: {'d': 2024-01-02} / {'d': 2024-01-13}", ""},
		"another column shows it":  {`{"a":"01-13-2024","b":"01-02-2024"}`, "a,b: 2024-01-13,2024-01-02", ""},
		"keys that differ in case": {`{"d":"01-02-2024","D":"01-13-2024"}`, "d,D_1: 2024-01-02,2024-01-13", ""},
		"no order fits":            {`{"d":"01-13-2024"}` + "\n" + `{"d":"13-01-2024"}`, "d: 01-13-2024 / 13-01-2024", ""},

		"a guess":                 {`{"d":"01-02-2024"}`, "d: 2024-02-01", guess},
		"a time, 24 hours":        {`{"d":"01-13-2024","t":"01-02-2024 13:04:05"}`, "d,t: 2024-01-13,2024-02-01 13:04:05", guess},
		"a time beside text":      {`{"a":"01-13-2024 13:04:05","b":"02-03-2024 13:04:05"}`, "a,b: 01-13-2024 13:04:05,2024-03-02 13:04:05", guess},
		"year first and short":    {`{"d":"2024-03-05"}` + "\n" + `{"d":"05-02-24"}`, "d: 2024-03-05 / 0005-02-24", mixed},
		"year first beside short": {`{"a":"2024-03-05","b":"01-02-24"}`, "a,b: 2024-03-05,2001-02-24", mixed},
		"a guess, time":           {`{"t":"01-02-24 03:04:05"}`, "t: 2001-02-24 03:04:05", guess},
		"two orders":              {`{"a":"13-01-2024","b":"01-13-2024"}`, "a,b: 2024-01-13,2024-01-13", mixed},
		"beside year first":       {`{"a":"2024-01-02","b":"01-13-2024"}`, "a,b: 2024-01-02,2024-01-13", mixed},
		"years of 2 and 4":        {`{"d":"01-02-24"}` + "\n" + `{"d":"13-02-2024"}`, "d: 2001-02-24 / 2024-02-13", mixed},

		"year first":            {`{"d":"2024-01-02","t":"2024-01-02T03:04:05Z"}`, "d,t: 2024-01-02,2024-01-02 03:04:05", ""},
		"text like a date":      {`{"d":"2024-01-02","part":"10-11-12"}` + "\n" + `{"d":"2024-01-03","part":"x"}`, "d,part: 2024-01-02,10-11-12 / 2024-01-03,x", ""},
		"beside a part number":  {`{"d":"01-02-2024","part":"10-11-12"}` + "\n" + `{"d":"01-13-2024","part":"x"}`, "d,part: 2024-01-02,10-11-12 / 2024-01-13,x", ""},
		"line break in it":      {`{"d":"01-02-2024\n"}` + "\n" + `{"d":"01-13-2024\n"}`, "d: 2024-01-02 / 2024-01-13", ""},
		"only text like a date": {`{"part":"10-11-12"}` + "\n" + `{"part":"x"}`, "part: 10-11-12 / x", ""},
	} {
		t.Run(name, func(t *testing.T) {
			got, logged := readWithLog(t, "in.json", c.content+"\n", nil)
			if got != c.want || strings.Count(logged, "WARN") != min(1, len(c.warning)) || !strings.Contains(logged, c.warning) {
				t.Errorf("got %q, want %q; log %q", got, c.want, logged)
			}
		})
	}

	// Anywhere in the file, also where one read ends and the next starts, and packed.
	for _, before := range []int{0, 65_500, 65_510, 65_520, 200_000} {
		content := `{"d":null,"x":"` + strings.Repeat("y", before) + `"}` + "\n" + `{"d":"01-02-2024","x":""}` + "\n" + `{"d":"01-13-2024","x":""}` + "\n"
		for name, content := range map[string]string{"in.json": content, "in.json.gz": gzipped(t, content)} {
			if got, _ := readWithLog(t, name, content, nil); !strings.HasSuffix(got, " / 2024-01-02, / 2024-01-13,") {
				t.Errorf("%s after %d bytes: %q", name, before, got[max(0, len(got)-40):])
			}
		}
	}
}

func TestJSON_StatedDateFormat(t *testing.T) {
	us := map[string]string{"dateformat": "%m/%d/%Y"}
	for name, c := range map[string]struct {
		content, want string
		options       map[string]string
		unused        bool
	}{
		"slashes":        {`{"d":"01/02/2024"}`, "d: 2024-01-02", us, false},
		"dashes":         {`{"d":"01-02-2024"}`, "d: 2024-01-02", map[string]string{"dateformat": "%m-%d-%Y"}, false},
		"in a list":      {`{"d":["01/02/2024"]}`, "d: [2024-01-02]", us, false},
		"others as text": {`{"d":"01/02/2024","e":"2024-01-02"}`, "d,e: 2024-01-02,2024-01-02", us, false},
		"time":           {`{"t":"01/02/2024 03:04"}`, "t: 2024-01-02 03:04:00", map[string]string{"timestampformat": "%m/%d/%Y %H:%M"}, false},
		"no fit":         {`{"d":"13/02/2024"}`, "d: 13/02/2024", us, true},
	} {
		got, logged := readWithLog(t, "in.json", c.content+"\n", c.options)
		if got != c.want || strings.Contains(logged, "no column was read with") != c.unused || strings.Count(logged, "WARN") > 1 {
			t.Errorf("%s: got %q, want %q; log %q", name, got, c.want, logged)
		}
	}
	for option, want := range map[string]string{"dateformat": "must have a day", "skip": `option "skip" is not supported for json`} {
		if _, err := readFile(t, "json", "in.json", `{"d":"01/02/2024"}`+"\n", map[string]string{option: ""}); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v", option, err)
		}
	}
}

func TestJSON_SuggestedDateFormatsWork(t *testing.T) {
	for content, want := range map[string][]string{
		`{"d":"01-02-2024"}`:        {"2024-02-01", "2024-01-02"},
		`{"d":"01-02-24"}`:          {"2001-02-24", "2024-02-01", "2024-01-02"},
		`{"t":"01-02-24 03:04:05"}`: {"2001-02-24 03:04:05", "2024-02-01 03:04:05", "2024-01-02 03:04:05"},
	} {
		_, logged := readWithLog(t, "in.json", content+"\n", nil)
		found := suggestion.FindAllStringSubmatch(logged, -1)
		if len(found) != len(want) {
			t.Errorf("%s: %d suggestions, want %d: %s", content, len(found), len(want), logged)
			continue
		}
		for i, line := range found {
			var s struct{ Options map[string]string }
			if err := yaml.Unmarshal([]byte("options:\n  "+line[1]+"\n"), &s); err != nil {
				t.Errorf("%s: %v", line[1], err)
				continue
			}
			if got, _ := readWithLog(t, "in.json", content+"\n", s.Options); !strings.HasSuffix(got, want[i]) {
				t.Errorf("%s with %s: got %q, want %s", content, line[1], got, want[i])
			}
		}
	}
}
