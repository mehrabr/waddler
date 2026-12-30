package runner_test

import (
	"context"
	"fmt"
	"log"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/mehrabr/waddler/internal/config"
	"github.com/mehrabr/waddler/internal/runner"
)

// onLog calls a function for every log message, before the run goes on.
type onLog struct {
	slog.Handler
	call func(message string)
}

func (h onLog) Handle(_ context.Context, r slog.Record) error {
	message := r.Message
	r.Attrs(func(a slog.Attr) bool { message += " " + a.String(); return true })
	h.call(message)
	return nil
}

// The types of a JSON file over 32 MB are detected once. If the file changes after
// that but before the transform, the result must come from the new rows, with their
// own types. If it changes later, the run must fail without output.
func TestRun_LargeJSONChangesDuringRun(t *testing.T) {
	const rows = 350_000
	pad := strings.Repeat("x", 80)
	lines := func(row string, n int) string { return strings.Repeat(row+`,"pad":"`+pad+"\"}\n", n) }
	before := lines(`{"amount":100`, rows)
	replace := func(content string) func(*testing.T, string) {
		return func(t *testing.T, path string) {
			if err := os.WriteFile(path+".new", []byte(content), 0o644); err != nil {
				t.Fatal(err)
			}
			if err := os.Rename(path+".new", path); err != nil {
				t.Fatal(err)
			}
		}
	}
	add := func(t *testing.T, path string) {
		f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		if _, err := f.WriteString(lines(`{"amount":0.5`, 1000)); err != nil {
			t.Fatal(err)
		}
	}
	for name, c := range map[string]struct {
		change func(*testing.T, string)
		want   string // part of the output or of the error
	}{
		"key renamed": {replace(lines(`{"total":100`, rows)), `"amount" not found`},
		"decimals":    {replace(lines(`{"amount":100.5`, rows)), "\n350000,35175000.0\n"},
		"rows added":  {add, "\n351000,35000500.0\n"},
		"gone":        {func(t *testing.T, path string) { _ = os.Remove(path) }, "in.json"},
		"rotated": {func(t *testing.T, path string) { // rows are added, and then the file is renamed
			add(t, path)
			if err := os.Rename(path, path+".1"); err != nil {
				t.Fatal(err)
			}
		}, "in.json"},
	} {
		for _, when := range []string{"registering source name=second", "running transform", "running validation"} {
			t.Run(name+", "+when, func(t *testing.T) {
				dir := t.TempDir()
				path, out := filepath.Join(dir, "in.json"), filepath.Join(dir, "out.csv")
				if err := os.WriteFile(path, []byte(before), 0o644); err != nil {
					t.Fatal(err)
				}
				changed := false
				got, err := runLogged(t, path, out, func(message string) {
					if !changed && strings.HasPrefix(message, when) {
						changed = true
						c.change(t, path)
					}
				})
				want := c.want
				gone := name == "gone" || name == "rotated"
				if when == "running validation" || when == "running transform" && !gone {
					want = "in.json changed during the run; run the pipeline again"
				}
				if !strings.Contains(got, want) || (err != nil) == strings.HasPrefix(want, "\n") {
					t.Errorf("got %q, want %q", got, want)
				}
				if _, statErr := os.Stat(out); (statErr != nil) != (err != nil) {
					t.Errorf("the run returned %v, but looking for its output: %v", err, statErr)
				}
			})
		}
	}

	t.Run("no change", func(t *testing.T) {
		dir := t.TempDir()
		path := filepath.Join(dir, "in.json")
		if err := os.WriteFile(path, []byte(before), 0o644); err != nil {
			t.Fatal(err)
		}
		got, err := runLogged(t, path, filepath.Join(dir, "out.csv"), func(string) {})
		if err != nil || got != "n,total\n350000,35000000\n" {
			t.Errorf("got %q", got)
		}
	})

	// A log that grew before the transform may go on growing.
	t.Run("keeps growing", func(t *testing.T) {
		dir := t.TempDir()
		path := filepath.Join(dir, "in.json")
		if err := os.WriteFile(path, []byte(before), 0o644); err != nil {
			t.Fatal(err)
		}
		registered, read := false, 0 // read is how often it had grown when the transform began
		got, err := runLogged(t, path, filepath.Join(dir, "out.csv"), func(message string) {
			registered = registered || strings.HasPrefix(message, "registering source name=second")
			if registered {
				add(t, path)
			}
			if registered && !strings.HasPrefix(message, "running validation") && !strings.HasPrefix(message, "all") && !strings.HasPrefix(message, "pipeline") {
				read++
			}
		})
		if want := fmt.Sprintf("n,total\n%d,%d.0\n", 350_000+1000*read, 35_000_000+500*read); err != nil || got != want {
			t.Errorf("got %q, want %q", got, want)
		}
	})
}

// callOnLog calls a function for every log message until the test ends.
func callOnLog(t *testing.T, call func(message string)) {
	// SetDefault also redirects the log package, which the old logger writes to.
	old, writer, flags := slog.Default(), log.Writer(), log.Flags()
	t.Cleanup(func() {
		slog.SetDefault(old)
		log.SetOutput(writer)
		log.SetFlags(flags)
	})
	slog.SetDefault(slog.New(onLog{slog.NewTextHandler(os.Stderr, nil), call}))
}

// runLogged runs a pipeline over the JSON file and a small second source, and
// returns the output or the error.
func runLogged(t *testing.T, path, out string, call func(message string)) (string, error) {
	t.Helper()
	callOnLog(t, call)
	_, err := runner.Run(&config.Pipeline{
		Name: "changes",
		Sources: []config.Source{
			{Name: "src", Type: "json", Path: path},
			{Name: "second", Type: "csv", Path: testdataPath("files/contacts.csv")},
		},
		Transform: "SELECT count(*) AS n, sum(amount) AS total FROM src",
		Validate:  []config.Assertion{{Name: "rows", SQL: "SELECT count(*) FROM ({transform})", Expect: ptr(int64(1))}},
		Output:    config.Output{Type: "csv", Path: out},
	})
	if err != nil {
		return err.Error(), err
	}
	text, err := os.ReadFile(out)
	if err != nil {
		t.Fatal(err)
	}
	return string(text), nil
}

func ptr[T any](v T) *T { return &v }
