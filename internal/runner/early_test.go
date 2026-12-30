package runner_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/mehrabr/waddler/internal/config"
	"github.com/mehrabr/waddler/internal/runner"
)

// The first source is broken, so reading it would give a different error. Every
// mistake must be reported before that, and an old output must stay as it is.
func TestRun_ReportsSimpleMistakesFirst(t *testing.T) {
	t.Setenv("MOTHERDUCK_TOKEN", "")
	t.Setenv("WADDLER_TEST_UNSET", "")
	dir := t.TempDir()
	write := func(name, content string) string {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	broken := config.Source{Name: "broken", Type: "csv", Path: write("broken.csv", "a,b\n1,2\n3\n")}
	good := write("good.csv", "a\n1\n")
	old := write("old.csv", "yesterday\n")
	absent := filepath.Join(dir, "absent")
	csvTo := func(path string) config.Output { return config.Output{Type: "csv", Path: path} }

	tests := []struct {
		name   string
		source config.Source
		output config.Output
		want   string
	}{
		{"csv", config.Source{Type: "csv", Path: absent}, csvTo(old),
			`runner: source "last": source "last": file not found: ` + absent},
		{"json", config.Source{Type: "json", Path: absent}, csvTo(old),
			`runner: source "last": source "last": file not found: ` + absent},
		{"parquet", config.Source{Type: "parquet", Path: absent}, csvTo(old),
			`runner: source "last": source "last": file not found: ` + absent},
		{"parquet pattern", config.Source{Type: "parquet", Path: absent + "*.parquet"}, csvTo(old),
			`runner: source "last": source "last": file not found: ` + absent + "*.parquet"},
		{"directory", config.Source{Type: "csv", Path: dir}, csvTo(old),
			`runner: source "last": source "last": ` + dir + ": this is a directory; name one file"},
		{"dsn", config.Source{Type: "postgres", DSN: "${WADDLER_TEST_UNSET}", Table: "t"}, csvTo(old),
			`runner: source "last": source "last": environment variable "WADDLER_TEST_UNSET" is not set`},
		{"dollar in password", config.Source{Type: "postgres", DSN: "password=pa$SEKRET", Table: "t"}, csvTo(old),
			`runner: source "last": source "last": the dsn has a '$' outside ${VAR}, or an unset variable; put the whole dsn in one variable`},
		{"source token", config.Source{Type: "motherduck", Table: "t"}, csvTo(old),
			`runner: source "last": source "last": set the MOTHERDUCK_TOKEN environment variable, or a token: ${VAR} field`},
		{"output token", config.Source{Type: "csv", Path: good},
			config.Output{Type: "motherduck", Table: "t", Token: "${WADDLER_TEST_UNSET}"},
			`runner: output: motherduck output: environment variable "WADDLER_TEST_UNSET" is not set`},
		{"output folder is a file", config.Source{Type: "csv", Path: good}, csvTo(filepath.Join(old, "sub", "out.csv")),
			"runner: output: loader: create output dir: mkdir " + old + ": not a directory"},
		{"output is a directory", config.Source{Type: "csv", Path: good}, csvTo(dir),
			"runner: output: loader: " + dir + " is a directory; name one file"},
		// Without a simple mistake the broken source is reported, and no folder is made.
		{"none", config.Source{Type: "csv", Path: good}, csvTo(filepath.Join(dir, "new", "out.csv")), `runner: source "broken"`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.source.Name = "last"
			_, err := runner.Run(&config.Pipeline{
				Name: "p", Sources: []config.Source{broken, tt.source}, Transform: "SELECT * FROM last", Output: tt.output,
			})
			if err == nil || !strings.HasPrefix(err.Error(), tt.want) {
				t.Errorf("error = %v\nwant %s", err, tt.want)
			}
			if got, err := os.ReadFile(old); err != nil || string(got) != "yesterday\n" {
				t.Errorf("old output = %q, %v", got, err)
			}
			if entries, err := os.ReadDir(dir); err != nil || len(entries) != 3 {
				t.Errorf("folder has %v, %v; want the 3 files from the start", entries, err)
			}
		})
	}
}
