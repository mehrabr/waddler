package config_test

import (
	"os"
	"strings"
	"testing"

	"github.com/mehrabr/waddler/internal/config"
)

func writeTmp(t *testing.T, content string) string {
	t.Helper()
	f, err := os.CreateTemp("", "waddler-*.yml")
	if err != nil {
		t.Fatal(err)
	}
	f.WriteString(content)
	f.Close()
	t.Cleanup(func() { os.Remove(f.Name()) })
	return f.Name()
}

func TestLoad_Valid(t *testing.T) {
	path := writeTmp(t, `
name: test
sources:
  - name: s1
    type: csv
    path: /tmp/fake.csv
transform: SELECT * FROM s1
output:
  type: parquet
  path: /tmp/out.parquet
`)
	p, err := config.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if p.Name != "test" {
		t.Errorf("got name %q", p.Name)
	}
}

func TestLoad_MissingName(t *testing.T) {
	path := writeTmp(t, `
sources:
  - name: s1
    type: csv
    path: x.csv
transform: SELECT 1
output:
  type: parquet
  path: out.parquet
`)
	if _, err := config.Load(path); err == nil {
		t.Error("expected error for missing name")
	}
}

func TestLoad_NoSources(t *testing.T) {
	path := writeTmp(t, `
name: nosrc
sources: []
transform: SELECT 1
output:
  type: parquet
  path: out.parquet
`)
	if _, err := config.Load(path); err == nil {
		t.Error("expected error for empty sources")
	}
}

func TestLoad_NoTransform(t *testing.T) {
	path := writeTmp(t, `
name: notransform
sources:
  - name: s1
    type: csv
    path: x.csv
output:
  type: parquet
  path: out.parquet
`)
	if _, err := config.Load(path); err == nil {
		t.Error("expected error for missing transform")
	}
}

func TestLoad_DuplicateSourceName(t *testing.T) {
	path := writeTmp(t, `
name: dup
sources:
  - name: s1
    type: csv
    path: a.csv
  - name: s1
    type: csv
    path: b.csv
transform: SELECT 1
output:
  type: parquet
  path: out.parquet
`)
	if _, err := config.Load(path); err == nil {
		t.Error("expected error for duplicate source name")
	}
}

func TestLoad_InvalidSourceName(t *testing.T) {
	path := writeTmp(t, `
name: badname
sources:
  - name: "bad name"
    type: csv
    path: a.csv
transform: SELECT 1
output:
  type: parquet
  path: out.parquet
`)
	if _, err := config.Load(path); err == nil {
		t.Error("expected error for source name that is not a valid identifier")
	}
}

func TestLoad_UnknownSourceType(t *testing.T) {
	path := writeTmp(t, `
name: badtype
sources:
  - name: s1
    type: excel
    path: x.xlsx
transform: SELECT 1
output:
  type: parquet
  path: out.parquet
`)
	if _, err := config.Load(path); err == nil {
		t.Error("expected error for unknown source type")
	}
}

func TestLoad_UnknownOutputType(t *testing.T) {
	path := writeTmp(t, `
name: badout
sources:
  - name: s1
    type: csv
    path: x.csv
transform: SELECT 1
output:
  type: avro
  path: out.avro
`)
	if _, err := config.Load(path); err == nil {
		t.Error("expected error for unknown output type")
	}
}

func TestLoad_FileNotFound(t *testing.T) {
	if _, err := config.Load("/no/such/file.yml"); err == nil {
		t.Error("expected error for nonexistent file")
	}
}

func TestLoad_MotherDuckOutput_MissingTable(t *testing.T) {
	path := writeTmp(t, `
name: md-no-table
sources:
  - name: s1
    type: csv
    path: x.csv
transform: SELECT * FROM s1
output:
  type: motherduck
  database: analytics
`)
	if _, err := config.Load(path); err == nil {
		t.Error("expected error for motherduck output without a table")
	}
}

func TestLoad_MotherDuckOutput_LiteralTokenRejected(t *testing.T) {
	path := writeTmp(t, `
name: md-literal-token
sources:
  - name: s1
    type: csv
    path: x.csv
transform: SELECT * FROM s1
output:
  type: motherduck
  table: t
  token: "literal-secret-token"
`)
	if _, err := config.Load(path); err == nil {
		t.Error("expected error: literal tokens in YAML must use ${VAR}")
	}
}

func TestLoad_MotherDuckOutput_EnvTokenAllowed(t *testing.T) {
	path := writeTmp(t, `
name: md-env-token
sources:
  - name: s1
    type: csv
    path: x.csv
transform: SELECT * FROM s1
output:
  type: motherduck
  table: t
  token: ${MOTHERDUCK_TOKEN}
`)
	if _, err := config.Load(path); err != nil {
		t.Fatalf("expected valid config with ${VAR} token, got: %v", err)
	}
}

func TestLoad_InvalidMode(t *testing.T) {
	path := writeTmp(t, `
name: md-bad-mode
sources:
  - name: s1
    type: csv
    path: x.csv
transform: SELECT * FROM s1
output:
  type: motherduck
  table: t
  mode: upsert
`)
	if _, err := config.Load(path); err == nil {
		t.Error("expected error for invalid output mode")
	}
}

func TestLoad_ParquetCompression(t *testing.T) {
	for compression, valid := range map[string]bool{
		`""`: true, "snappy": true, "zstd": true, "gzip": true, "lz4": true, "uncompressed": true,
		"brotli": false, "zstandard": false, "ZSTD": false,
	} {
		path := writeTmp(t, `
name: compression
sources:
  - name: s1
    type: csv
    path: x.csv
transform: SELECT * FROM s1
output:
  type: parquet
  path: out.parquet
  compression: `+compression+"\n")
		_, err := config.Load(path)
		if valid && err != nil {
			t.Errorf("compression %s: %v", compression, err)
		}
		if !valid && (err == nil || !strings.Contains(err.Error(), `unsupported parquet compression "`+compression+`"`)) {
			t.Errorf("compression %s: error = %v, want one that names it", compression, err)
		}
	}
}

func TestPipeline_ReadsAll(t *testing.T) {
	for sql, want := range map[string]bool{
		"SELECT * FROM s": true,
		"select id\nfrom S\nwhere id = 7\norder by id;\n":      true,
		`FROM "s" WHERE id IN (1, 2)`:                          true,
		"SELECT credit_limit, sum(x) FROM s GROUP BY ALL":      true,
		"SELECT valid_from FROM s":                             true,
		"SELECT * FROM s LIMIT 10":                             false,
		"SELECT * FROM s WHERE id<5LIMIT 10":                   false,
		"SELECT * FROM s ORDER BY id FETCH FIRST ROW ONLY":     false,
		"SELECT * FROM s, d":                                   false,
		"SELECT * FROM s/**/, d":                               false,
		"SELECT * FROM s -- WHERE\n, d":                        false,
		"SELECT * FROM s x, d WHERE true":                      false,
		"SELECT * FROM d, s":                                   false,
		"SELECT * FROM s JOIN d USING (id)":                    false,
		"SELECT ' from s where ' FROM pg_s.public.big, d":      false,
		"SELECT 'valid_from s where ' FROM pg_s.public.big, d": false,
		"SELECT * FROM s2":                                     false,
		"SELECT * FROM s.d":                                    false,
		"SELECT * FROM s WHERE id IN (SELECT 5)":               false,
		"SELECT * FROM s WHERE id IN (FROM d)":                 false,
		"SELECT * FROM s WHERE id IN (TABLE d)":                false,
		"WITH d AS (FROM s) SELECT * FROM d":                   false,
		"SELECT * FROM s QUALIFY row_number() OVER () < 3":     false,
		"SELECT * FROM s UNION ALL SELECT * FROM s":            false,
		"SELECT * FROM s WHERE note = 'no limit'":              false,
		"SELECT * FROM s WHERE extract(year FROM ts) = 2024":   false,
		"SELECT 1": false,
	} {
		p := config.Pipeline{Sources: []config.Source{{Name: "s"}}, Transform: sql}
		if got := p.ReadsAll(); got != want {
			t.Errorf("%s: got %v, want %v", sql, got, want)
		}
		p.Sources = append(p.Sources, config.Source{Name: "d"})
		if p.ReadsAll() {
			t.Errorf("%s: got true with two sources", sql)
		}
	}
	for check, want := range map[string]bool{
		"SELECT count(*) FROM ({transform}) LIMIT 1": true,
		"SELECT count(*) FROM s":                     false,
		"SELECT count(*) FROM pg_s.public.big":       false,
	} {
		p := config.Pipeline{Sources: []config.Source{{Name: "s"}}, Transform: "FROM s", Validate: []config.Assertion{{SQL: check}}}
		if got := p.ReadsAll(); got != want {
			t.Errorf("check %s: got %v, want %v", check, got, want)
		}
	}
}
