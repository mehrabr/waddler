package config

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"regexp"
	"strings"

	"gopkg.in/yaml.v3"

	"github.com/mehrabr/waddler/internal/sqlutil"
)

type Pipeline struct {
	Name        string      `yaml:"name"`
	Description string      `yaml:"description"`
	Sources     []Source    `yaml:"sources"`
	Transform   string      `yaml:"transform"`
	Validate    []Assertion `yaml:"validate"`
	Output      Output      `yaml:"output"`
	Schedule    string      `yaml:"schedule"`
}

type Source struct {
	Name     string            `yaml:"name"`
	Type     string            `yaml:"type"`
	Path     string            `yaml:"path"`     // csv, json, parquet
	DSN      string            `yaml:"dsn"`      // postgres (may use ${VAR})
	Table    string            `yaml:"table"`    // postgres, motherduck
	Database string            `yaml:"database"` // motherduck
	Token    string            `yaml:"token"`    // motherduck — must use ${VAR}
	Options  map[string]string `yaml:"options"`  // e.g. postgres schema

	ReadsAll bool     `yaml:"-"` // Pipeline.ReadsAll, for the postgres source
	SQL      []string `yaml:"-"` // the statements that read the source, for json
}

type Output struct {
	Type        string `yaml:"type"`
	Path        string `yaml:"path"`        // parquet, csv
	Database    string `yaml:"database"`    // motherduck
	Table       string `yaml:"table"`       // motherduck
	Compression string `yaml:"compression"` // parquet
	Mode        string `yaml:"mode"`        // motherduck: replace (default) | append
	Token       string `yaml:"token"`       // motherduck — must use ${VAR}
}

// Assertion is one data-quality rule in the validate[] block.
type Assertion struct {
	Name      string `yaml:"name"`
	SQL       string `yaml:"sql"`
	Expect    *int64 `yaml:"expect"`
	ExpectMin *int64 `yaml:"expect_min"`
	ExpectMax *int64 `yaml:"expect_max"`
}

// HasSchedule reports whether the pipeline has a cron schedule configured.
func (p *Pipeline) HasSchedule() bool {
	return strings.TrimSpace(p.Schedule) != ""
}

// Words, wherever they appear, that can add a second read or stop the first one early.
var complexSQL = regexp.MustCompile(`(?i)(^|[^a-z_])(limit|fetch|offset|sample|exists|join|union|intersect|except|with|qualify|` +
	`table|values|pivot|unpivot|describe|summarize|show)\b`)
var selectWord = regexp.MustCompile(`(?i)(^|[^a-z_])select\b`)
var fromWord = regexp.MustCompile(`(?i)(^|[^a-z_])from\b`)

// ReadsAll reports whether the pipeline surely reads its one source once and to
// the end: SELECT ... FROM source, then at most WHERE, GROUP BY or ORDER BY. Any
// doubt means no. For example, a join can stop early when its other side turns out
// to be empty. The test is on the text, so a word in a string or a comment can only
// change a yes to a no.
func (p *Pipeline) ReadsAll() bool {
	if len(p.Sources) != 1 {
		return false
	}
	name := regexp.QuoteMeta(p.Sources[0].Name)
	for _, a := range p.Validate { // a check can read the source too, also as pg_<name>
		if regexp.MustCompile(`(?i)(^|[^a-z0-9])` + name + `([^a-z0-9]|$)`).MatchString(a.SQL) {
			return false
		}
	}
	return !complexSQL.MatchString(p.Transform) &&
		len(selectWord.FindAllString(p.Transform, 2)) < 2 &&
		len(fromWord.FindAllString(p.Transform, 2)) == 1 &&
		regexp.MustCompile(`(?i)(^|[^a-z_])from\s+("`+name+`"|`+name+`)\s*(;?\s*$|\s(where|group|order)\b)`).MatchString(p.Transform)
}

func Load(path string) (*Pipeline, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("cannot read pipeline file %q: %w", path, err)
	}
	var p Pipeline
	dec := yaml.NewDecoder(bytes.NewReader(data))
	// Without this, a misspelled key such as "validates" is ignored, and the
	// checks under it never run.
	dec.KnownFields(true)
	if err := dec.Decode(&p); err != nil && !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("invalid YAML in %q: %s", path, unknownKey.ReplaceAllStringFunc(err.Error(), nameKey))
	}
	var rest any
	if err := dec.Decode(&rest); !errors.Is(err, io.EOF) && (err != nil || rest != nil) {
		return nil, fmt.Errorf("invalid YAML in %q: a file holds one pipeline; remove the second one, after ---", path)
	}
	return &p, validate(&p)
}

// unknownKey matches the yaml package's message, which names a Go type.
var unknownKey = regexp.MustCompile(`field (.+) not found in type config\.\w+`)
var plainKey = regexp.MustCompile(`^\w{1,40}$`)

// nameKey does not repeat a key that is not a plain word. Without a space after
// the colon, {dsn:postgres://user:password@host} is one key.
func nameKey(message string) string {
	if key := unknownKey.FindStringSubmatch(message)[1]; plainKey.MatchString(key) {
		return fmt.Sprintf("unknown key %q", key)
	}
	return "unknown key (not shown, it may hold a password); check the space after each colon"
}

var validSourceTypes = map[string]bool{
	"csv": true, "json": true, "parquet": true, "postgres": true, "motherduck": true,
}

var validOutputTypes = map[string]bool{
	"parquet": true, "csv": true, "motherduck": true,
}

func validate(p *Pipeline) error {
	if strings.TrimSpace(p.Name) == "" {
		return fmt.Errorf("pipeline is missing a 'name' field")
	}
	if len(p.Sources) == 0 {
		return fmt.Errorf("pipeline %q has no sources defined", p.Name)
	}
	if strings.TrimSpace(p.Transform) == "" {
		return fmt.Errorf("pipeline %q has no transform SQL", p.Name)
	}

	seen := make(map[string]string)
	for i, s := range p.Sources {
		if s.Name == "" {
			return fmt.Errorf("source #%d is missing a 'name'", i+1)
		}
		if !sqlutil.IsSimpleIdent(s.Name) {
			return fmt.Errorf("source name %q must be a valid identifier (letters, digits, underscores; not starting with a digit) so you can reference it in transform SQL", s.Name)
		}
		if other, ok := seen[strings.ToLower(s.Name)]; ok && other != s.Name {
			return fmt.Errorf("source names %q and %q differ only in case, which SQL ignores — each source name must be unique", other, s.Name)
		} else if ok {
			return fmt.Errorf("duplicate source name %q — each source name must be unique", s.Name)
		}
		seen[strings.ToLower(s.Name)] = s.Name

		if !validSourceTypes[s.Type] {
			return fmt.Errorf("source %q has unknown type %q (valid: csv, json, parquet, postgres, motherduck)", s.Name, s.Type)
		}
		switch s.Type {
		case "csv", "json", "parquet":
			if s.Path == "" {
				return fmt.Errorf("source %q (type=%s) requires a 'path'", s.Name, s.Type)
			}
		case "postgres":
			if s.DSN == "" {
				return fmt.Errorf("source %q (type=postgres) requires a 'dsn'", s.Name)
			}
			if s.Table == "" {
				return fmt.Errorf("source %q (type=postgres) requires a 'table'", s.Name)
			}
		case "motherduck":
			if s.Table == "" {
				return fmt.Errorf("source %q (type=motherduck) requires a 'table'", s.Name)
			}
			if err := requireEnvToken(fmt.Sprintf("source %q token", s.Name), s.Token); err != nil {
				return err
			}
		}
	}

	for i, a := range p.Validate {
		rule := fmt.Sprintf("validate rule #%d", i+1)
		if a.Name != "" {
			rule = fmt.Sprintf("validate rule %q", a.Name)
		}
		if strings.TrimSpace(a.SQL) == "" {
			return fmt.Errorf("%s has no 'sql'", rule)
		}
		if a.Expect == nil && a.ExpectMin == nil && a.ExpectMax == nil {
			return fmt.Errorf("%s would always pass: add expect, expect_min or expect_max", rule)
		}
	}

	if !validOutputTypes[p.Output.Type] {
		return fmt.Errorf("output type %q is not supported (valid: parquet, csv, motherduck)", p.Output.Type)
	}
	switch p.Output.Type {
	case "parquet", "csv":
		if p.Output.Path == "" {
			return fmt.Errorf("output (type=%s) requires a 'path'", p.Output.Type)
		}
		if p.Output.Mode != "" && p.Output.Mode != "replace" {
			return fmt.Errorf("output mode %q is only for motherduck: a %s output always replaces the file", p.Output.Mode, p.Output.Type)
		}
		if p.Output.Type == "parquet" {
			if err := CheckCompression(p.Output.Compression); err != nil {
				return fmt.Errorf("output: %w", err)
			}
		}
	case "motherduck":
		if p.Output.Table == "" {
			return fmt.Errorf("output (type=motherduck) requires a 'table'")
		}
		if err := requireMode(p.Output.Mode); err != nil {
			return err
		}
		if err := requireEnvToken("output token", p.Output.Token); err != nil {
			return err
		}
	}
	return nil
}

// CheckCompression returns an error unless compression is empty or one that
// waddler can write Parquet with.
func CheckCompression(compression string) error {
	switch compression {
	case "", "snappy", "zstd", "gzip", "lz4", "uncompressed":
		return nil
	}
	return fmt.Errorf("unsupported parquet compression %q (valid: snappy, zstd, gzip, lz4, uncompressed)", compression)
}

func requireMode(mode string) error {
	if mode != "" && mode != "replace" && mode != "append" {
		return fmt.Errorf("output mode %q is invalid (valid: replace, append)", mode)
	}
	return nil
}

// requireEnvToken rejects bare literal tokens in YAML — they must reference an
// environment variable via ${VAR}. An empty token is allowed (the token then
// comes from an environment variable resolved at run time).
func requireEnvToken(field, token string) error {
	if token == "" {
		return nil
	}
	if !strings.Contains(token, "${") {
		return fmt.Errorf("%s must reference an environment variable, e.g. token: ${MOTHERDUCK_TOKEN} — never put secrets in YAML files", field)
	}
	return nil
}
