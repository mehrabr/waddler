package main_test

import (
	"context"
	"encoding/csv"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

const (
	buildTimeout   = 9 * time.Minute // a cold build compiles against DuckDB
	commandTimeout = time.Minute
)

// waddlerBin is the binary built once by TestMain.
var waddlerBin string

func TestMain(m *testing.M) { os.Exit(buildAndRun(m)) }

func buildAndRun(m *testing.M) int {
	dir, err := os.MkdirTemp("", "waddler-commands-")
	if err != nil {
		fmt.Fprintln(os.Stderr, "create build dir:", err)
		return 1
	}
	defer os.RemoveAll(dir)

	waddlerBin = filepath.Join(dir, "waddler")
	ctx, cancel := context.WithTimeout(context.Background(), buildTimeout)
	defer cancel()
	build := exec.CommandContext(ctx, "go", "build", "-o", waddlerBin, ".")
	build.Env = append(os.Environ(), "CGO_ENABLED=1")
	if out, err := build.CombinedOutput(); err != nil {
		fmt.Fprintf(os.Stderr, "build waddler: %v\n%s", err, out)
		return 1
	}
	return m.Run()
}

// trackInputs stats everything the binary is built from or reads. Go's test
// cache records only the files a test touches itself, not those used by go
// build or the binary, so without this it would reuse a pass after they change.
// It has no effect in TestMain, because recording starts in m.Run.
var trackInputs = sync.OnceValue(func() error {
	for _, name := range []string{"go.mod", "go.sum", "cmd", "internal", "testdata"} {
		err := filepath.WalkDir(filepath.Join("..", "..", name), func(path string, _ fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			_, err = os.Stat(path)
			return err
		})
		if err != nil {
			return err
		}
	}
	return nil
})

type cmdResult struct {
	exitCode       int
	stdout, stderr string
}

// waddler runs the binary in an empty directory. A command that does not exit
// by itself fails the test.
func waddler(t *testing.T, args ...string) cmdResult {
	t.Helper()
	if err := trackInputs(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()

	var stdout, stderr strings.Builder
	cmd := exec.CommandContext(ctx, waddlerBin, args...)
	cmd.Dir = t.TempDir()
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	cmd.WaitDelay = 5 * time.Second
	err := cmd.Run()
	if ctx.Err() != nil {
		t.Fatalf("waddler %v did not exit within %s\nstdout:\n%s\nstderr:\n%s", args, commandTimeout, &stdout, &stderr)
	}
	var exitErr *exec.ExitError
	if err != nil && !errors.As(err, &exitErr) {
		t.Fatalf("waddler %v did not run: %v", args, err)
	}
	return cmdResult{cmd.ProcessState.ExitCode(), stdout.String(), stderr.String()}
}

func (r cmdResult) wantExit(t *testing.T, code int) {
	t.Helper()
	if r.exitCode != code {
		t.Errorf("exit code = %d, want %d\nstdout:\n%s\nstderr:\n%s", r.exitCode, code, r.stdout, r.stderr)
	}
}

func wantContains(t *testing.T, where, got string, wants ...string) {
	t.Helper()
	for _, want := range wants {
		if !strings.Contains(got, want) {
			t.Errorf("%s does not contain %q, got:\n%s", where, want, got)
		}
	}
}

// pipeline describes a CSV to CSV pipeline over testdata/. Zero fields get
// working defaults; extra is appended as raw top-level YAML.
type pipeline struct {
	donations string
	transform string
	output    string
	extra     string
}

const totalsSQL = `SELECT o.name, SUM(d.amount)::DECIMAL(10,2) AS total, COUNT(*) AS gifts
FROM donations d JOIN donors o USING (donor_id) GROUP BY o.name ORDER BY o.name`

// write saves the pipeline to a temporary folder and returns its path and the
// path of the output it is configured to write.
func (p pipeline) write(t *testing.T) (file, output string) {
	t.Helper()
	if p.donations == "" {
		p.donations = testdata(t, "donations.csv")
	}
	if p.transform == "" {
		p.transform = totalsSQL
	}
	dir := t.TempDir()
	output = p.output
	if output == "" {
		output = filepath.Join(dir, "out", "totals.csv")
	}
	yaml := fmt.Sprintf(`name: donor-totals
sources:
  - {name: donations, type: csv, path: %q}
  - {name: donors, type: csv, path: %q}
transform: %q
output: {type: csv, path: %q}
%s
`, p.donations, testdata(t, "donors.csv"), p.transform, output, p.extra)
	return writeFile(t, dir, yaml), output
}

func writeFile(t *testing.T, dir, content string) string {
	t.Helper()
	file := filepath.Join(dir, "pipeline.yml")
	if err := os.WriteFile(file, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return file
}

func testdata(t *testing.T, name string) string {
	t.Helper()
	path, err := filepath.Abs(filepath.Join("..", "..", "testdata", name))
	if err != nil {
		t.Fatal(err)
	}
	return path
}

func wantNoFile(t *testing.T, path string) {
	t.Helper()
	if _, err := os.Stat(path); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("%s should not exist, stat error = %v", path, err)
	}
}

// Rules over the default transform, which returns 3 rows, one with total 0.
func rules(lines ...string) string {
	return "validate:\n" + strings.Join(lines, "\n")
}

func zeroTotals(check string) string {
	return "  - {name: zero totals, sql: 'SELECT COUNT(*) FROM ({transform}) WHERE total = 0', " + check + "}"
}

func rowCount(check string) string {
	return "  - {name: row count, sql: 'SELECT COUNT(*) FROM ({transform})', " + check + "}"
}

func TestRun_WritesOutput(t *testing.T) {
	file, output := pipeline{extra: rules(
		zeroTotals("expect: 1"), rowCount("expect_min: 3"), rowCount("expect_max: 3"),
	)}.write(t)

	r := waddler(t, "run", file)
	r.wantExit(t, 0)
	wantContains(t, "stdout", r.stdout, "donor-totals: 3 rows", output)

	f, err := os.Open(output)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	got, err := csv.NewReader(f).ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	want := [][]string{
		{"name", "total", "gifts"},
		{"Alice Rao", "750.00", "2"},
		{"Bob Kim", "75.00", "1"},
		{"Carol Wu", "0.00", "1"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("output = %v, want %v", got, want)
	}
}

func TestRun_FailureLeavesNoOutput(t *testing.T) {
	missingCSV := filepath.Join(t.TempDir(), "absent.csv")
	tests := []struct {
		name     string
		pipeline pipeline
		want     []string
	}{
		{"expect", pipeline{extra: rules(zeroTotals("expect: 0"))},
			[]string{"validation failed", `"zero totals": expected 0, got 1`}},
		{"expect_min", pipeline{extra: rules(rowCount("expect_min: 4"))},
			[]string{"validation failed", `"row count": expected >= 4, got 3`}},
		{"expect_max", pipeline{extra: rules(rowCount("expect_max: 2"))},
			[]string{"validation failed", `"row count": expected <= 2, got 3`}},
		{"only first rule fails", pipeline{extra: rules(zeroTotals("expect: 0"), rowCount("expect: 3"))},
			[]string{"validation failed", `"zero totals": expected 0, got 1`}},
		{"only last rule fails", pipeline{extra: rules(zeroTotals("expect: 1"), rowCount("expect: 2"))},
			[]string{"validation failed", `"row count": expected 2, got 3`}},
		{"bad SQL", pipeline{transform: "SELECT no_such_column FROM donations"},
			[]string{"transform error", "no_such_column"}},
		{"bad SQL in a rule", pipeline{extra: rules("  - {name: typo, sql: SELECT no_such_column, expect: 1}")},
			[]string{"validation failed", `"typo"`, "no_such_column"}},
		{"bad SQL does not hide other rules", pipeline{extra: rules(rowCount("expect: 2"),
			"  - {name: typo, sql: SELECT no_such_column, expect: 1}", zeroTotals("expect: 0"))},
			[]string{`"row count": expected 2, got 3`, `"typo": `, "no_such_column", `"zero totals": expected 0, got 1`}},
		{"rules without a name", pipeline{extra: rules("  - {sql: SELECT no_such_column, expect: 1}", "  - {sql: SELECT 1, expect: 2}")},
			[]string{"✗ rule #1: ", "no_such_column", "✗ rule #2: expected 2, got 1"}},
		{"missing source file", pipeline{donations: missingCSV},
			[]string{`source "donations"`, "file not found: " + missingCSV}},
		{"broken config", pipeline{transform: " "},
			[]string{`pipeline "donor-totals" has no transform SQL`}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			file, output := tt.pipeline.write(t)
			r := waddler(t, "run", file)
			r.wantExit(t, 1)
			wantContains(t, "stderr", r.stderr, tt.want...)
			if r.stdout != "" {
				t.Errorf("failed run wrote to stdout: %q", r.stdout)
			}
			wantNoFile(t, output)
		})
	}
}

// These paths fail for root too, unlike a read-only folder.
func TestRun_UnwritableOutput(t *testing.T) {
	file := writeFile(t, t.TempDir(), "not a folder")
	tests := []struct {
		name, output string
	}{
		{"parent is a file", filepath.Join(file, "totals.csv")},                    // found before the run
		{"path is a folder", t.TempDir()},                                          // found before the run
		{"name is too long", filepath.Join(t.TempDir(), strings.Repeat("x", 300))}, // fails in the export itself
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pipelineFile, output := pipeline{output: tt.output}.write(t)
			r := waddler(t, "run", pipelineFile)
			r.wantExit(t, 1)
			wantContains(t, "stderr", r.stderr, "pipeline failed: runner: output:")
			if r.stdout != "" {
				t.Errorf("failed run wrote to stdout: %q", r.stdout)
			}
			if info, err := os.Stat(output); err == nil && !info.IsDir() {
				t.Errorf("failed run left a file at %s", output)
			}
		})
	}
}

func TestValidate_GoodPipeline(t *testing.T) {
	file, output := pipeline{}.write(t)
	r := waddler(t, "validate", file)
	r.wantExit(t, 0)
	wantContains(t, "stdout", r.stdout, "pipeline config is valid")
	wantNoFile(t, output) // validate must not run the pipeline
}

func TestValidate_BrokenPipeline(t *testing.T) {
	noTransform, _ := pipeline{transform: " "}.write(t)
	tests := []struct {
		name, file, want string
	}{
		{"no transform", noTransform, `pipeline "donor-totals" has no transform SQL`},
		{"no name", writeFile(t, t.TempDir(), "description: nameless\n"), "missing a 'name' field"},
		{"not YAML", writeFile(t, t.TempDir(), "name: [unclosed\n"), "invalid YAML"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := waddler(t, "validate", tt.file)
			r.wantExit(t, 1)
			wantContains(t, "stderr", r.stderr, tt.want)
			if r.stdout != "" {
				t.Errorf("broken pipeline wrote to stdout: %q", r.stdout)
			}
		})
	}
}

// An error is one line on stderr after the log. How to use a command is shown only if
// the command line is wrong.
func TestErrorIsPrintedOnce(t *testing.T) {
	missing, _ := pipeline{donations: "absent.csv"}.write(t)
	noTransform, _ := pipeline{transform: " "}.write(t)
	const noTransformError = `pipeline "donor-totals" has no transform SQL`
	const usage = "Usage:\n  waddler run [pipeline.yml]"
	for _, tt := range []struct {
		name        string
		args        []string
		want, usage string
	}{
		{"source", []string{"run", missing}, `❌ pipeline failed: runner: source "donations": file not found: absent.csv`, ""},
		{"run", []string{"run", noTransform}, "❌ " + noTransformError, ""},
		{"validate", []string{"validate", noTransform}, "❌ " + noTransformError, ""},
		{"serve", []string{"serve", noTransform}, noTransformError, ""},
		{"no argument", []string{"run"}, "accepts 1 arg(s), received 0", usage},
		{"unknown flag", []string{"run", "--fast", missing}, "unknown flag: --fast", usage},
		{"unknown command", []string{"fly"}, `unknown command "fly" for "waddler"`, "Run 'waddler --help' for usage."},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r := waddler(t, tt.args...)
			r.wantExit(t, 1)
			_, after, found := strings.Cut(r.stderr, "Error: "+tt.want+"\n")
			if !found || strings.Count(r.stderr, tt.want) != 1 || r.stdout != "" {
				t.Errorf("want %q once, on stderr\nstdout:\n%s\nstderr:\n%s", tt.want, r.stdout, r.stderr)
			}
			if !strings.HasPrefix(after, tt.usage) || tt.usage == "" && after != "" {
				t.Errorf("after the error: %q, want %q", after, tt.usage)
			}
		})
	}
}

func TestMissingPipelineFile(t *testing.T) {
	for _, command := range []string{"run", "validate", "serve"} {
		t.Run(command, func(t *testing.T) {
			file := filepath.Join(t.TempDir(), "absent.yml")
			r := waddler(t, command, file)
			r.wantExit(t, 1)
			wantContains(t, "output", r.stdout+r.stderr, "cannot read pipeline file", file)
		})
	}
}

func TestMissingArgument(t *testing.T) {
	for _, command := range []string{"run", "validate", "serve"} {
		t.Run(command, func(t *testing.T) {
			r := waddler(t, command)
			r.wantExit(t, 1)
			wantContains(t, "stderr", r.stderr, "accepts 1 arg(s), received 0")
		})
	}
}

func TestServe_RejectsSchedule(t *testing.T) {
	tests := []struct {
		name, extra, want string
	}{
		{"missing", "", "no 'schedule' field in pipeline"},
		{"blank", `schedule: "  "`, "no 'schedule' field in pipeline"},
		{"not cron", `schedule: "every morning"`, `invalid cron expression "every morning"`},
		{"hour out of range", `schedule: "0 25 * * *"`, `invalid cron expression "0 25 * * *"`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			file, output := pipeline{extra: tt.extra}.write(t)
			r := waddler(t, "serve", file)
			r.wantExit(t, 1)
			wantContains(t, "stderr", r.stderr, tt.want)
			if strings.Contains(r.stdout, "Scheduler running") {
				t.Errorf("scheduler started: %q", r.stdout)
			}
			wantNoFile(t, output)
		})
	}
}

// logFile collects output from a running command.
type logFile struct {
	mu   sync.Mutex
	text strings.Builder
}

func (l *logFile) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.text.Write(p)
}

func (l *logFile) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.text.String()
}

// waitFor waits until the log has text at least n times.
func (l *logFile) waitFor(t *testing.T, text string, n int) {
	t.Helper()
	for deadline := time.Now().Add(commandTimeout); strings.Count(l.String(), text) < n; time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("the log does not have %q %d times:\n%s", text, n, l)
		}
	}
}

// The first run waits on a named pipe until the test writes to it, so it is
// slow for as long as the test needs.
func TestServe_RunsDoNotOverlap(t *testing.T) {
	if err := trackInputs(); err != nil {
		t.Fatal(err)
	}
	const start, done, skip = "starting pipeline", "pipeline complete", "skipped this scheduled run"
	content, err := os.ReadFile(testdata(t, "donations.csv"))
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	donations, pipe := filepath.Join(dir, "donations.csv"), filepath.Join(dir, "pipe")
	if out, err := exec.Command("mkfifo", pipe).CombinedOutput(); err != nil {
		t.Skipf("this test needs mkfifo: %v\n%s", err, out)
	}
	if err := os.Link(pipe, donations); err != nil {
		t.Fatal(err)
	}

	file, output := pipeline{donations: donations, extra: `schedule: "@every 1s"`}.write(t)
	log := &logFile{}
	cmd := exec.Command(waddlerBin, "serve", file)
	cmd.Dir = dir
	cmd.Stderr = log
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	stop := sync.OnceFunc(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	})
	defer stop()

	log.waitFor(t, skip, 2)
	if n := strings.Count(log.String(), start); n != 1 {
		t.Errorf("%d runs started while the first was still going, want 1:\n%s", n, log)
	}
	wantContains(t, "log", log.String(), "running_for=")
	wantNoFile(t, output)

	// Later reads get a normal file, and the first run gets its data.
	if err := os.WriteFile(donations+".new", content, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(donations+".new", donations); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(pipe, content, 0); err != nil {
		t.Fatal(err)
	}
	log.waitFor(t, done, 3)
	stop()

	running := false
	for _, line := range strings.Split(log.String(), "\n") {
		switch {
		case strings.Contains(line, start):
			if running {
				t.Fatalf("two runs overlap:\n%s", log)
			}
			running = true
		case strings.Contains(line, done):
			running = false
		case strings.Contains(line, "pipeline failed"):
			t.Fatalf("a run failed:\n%s", log)
		}
	}
	got, err := os.ReadFile(output)
	if err != nil {
		t.Fatal(err)
	}
	if want := "name,total,gifts\nAlice Rao,750.00,2\nBob Kim,75.00,1\nCarol Wu,0.00,1\n"; string(got) != want {
		t.Errorf("output = %q, want %q", got, want)
	}
}

// The log is the only place where a failed scheduled run shows.
func TestServe_LogsAFailedRun(t *testing.T) {
	file, _ := pipeline{donations: "absent.csv", extra: `schedule: "@every 1s"`}.write(t)
	log := &logFile{}
	cmd := exec.Command(waddlerBin, "serve", file)
	cmd.Dir, cmd.Stderr = t.TempDir(), log
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	}()
	log.waitFor(t, "file not found: absent.csv", 1)
	wantContains(t, "log", log.String(), "ERROR pipeline failed", "donations")
}

func TestSources_ListsTypes(t *testing.T) {
	r := waddler(t, "sources")
	r.wantExit(t, 0)

	// Indented "type — description" lines, grouped by the heading above them.
	got := map[string][]string{}
	heading := ""
	for _, line := range strings.Split(r.stdout, "\n") {
		if name, _, ok := strings.Cut(line, " — "); ok && strings.HasPrefix(line, "  ") {
			got[heading] = append(got[heading], strings.TrimSpace(name))
		} else if line != "" && !strings.HasPrefix(line, " ") {
			heading = strings.TrimSuffix(line, ":")
		}
	}
	want := map[string][]string{
		"Sources": {"csv", "json", "parquet", "postgres", "motherduck"},
		"Outputs": {"parquet", "csv", "motherduck"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("listed types = %v, want %v\nstdout:\n%s", got, want, r.stdout)
	}
}

func TestRun_KilledRunLeavesNoPartialOutput(t *testing.T) {
	file, output := pipeline{transform: "SELECT i, 'row ' || i AS label FROM range(30000000) r(i)"}.write(t)
	cmd := exec.Command(waddlerBin, "run", file)
	cmd.Dir = t.TempDir()
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	exited := make(chan error, 1)
	go func() { exited <- cmd.Wait() }()
	for started := false; !started; time.Sleep(5 * time.Millisecond) {
		select {
		case err := <-exited:
			t.Fatalf("the run ended before it could be killed: %v", err)
		default:
		}
		entries, _ := os.ReadDir(filepath.Dir(output))
		for _, e := range entries {
			info, err := e.Info()
			started = started || err == nil && info.Size() > 1<<20
		}
	}
	if err := cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	<-exited
	wantNoFile(t, output)
}

func TestRun_HomeFolderOutput(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	file, _ := pipeline{output: "~/reports/totals.csv"}.write(t)
	waddler(t, "run", file).wantExit(t, 0)
	if _, err := os.Stat(filepath.Join(home, "reports", "totals.csv")); err != nil {
		t.Error(err)
	}
}

// Standard output is often a log that other programs add to.
func TestRun_StdoutKeepsTheLog(t *testing.T) {
	file, _ := pipeline{output: "/dev/stdout"}.write(t)
	log := filepath.Join(t.TempDir(), "log")
	cmd := exec.Command("sh", "-c", `{ "$0" run "$1" 2>/dev/null && echo after; } >>"$2"`, waddlerBin, file, log)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	got, _ := os.ReadFile(log)
	wantContains(t, "log", string(got), "after") // lost if the run renames a file over the log
}

// A run that is stopped removes its folder for data that does not fit in memory.
func TestRun_StoppedRunLeavesNoSpillFolder(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Windows cannot send these signals")
	}
	const slow = "SELECT sum(sqrt(i)) AS n FROM range(1000000000000) r(i)"
	dir := t.TempDir()
	folders := func(pattern string) []string {
		found, err := filepath.Glob(filepath.Join(dir, ".waddler-spill-*", pattern))
		if err != nil {
			t.Fatal(err)
		}
		return found
	}
	for _, sig := range []syscall.Signal{syscall.SIGINT, syscall.SIGTERM, syscall.SIGHUP} {
		if signal.Ignored(sig) {
			continue // the tests run under nohup, and so would waddler
		}
		file, _ := pipeline{transform: slow}.write(t)
		cmd := exec.Command(waddlerBin, "run", file)
		cmd.Dir = dir
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		deadline := time.Now().Add(10 * time.Second)
		for len(folders("")) != 1 && time.Now().Before(deadline) {
			time.Sleep(5 * time.Millisecond)
		}
		found := folders("")
		if len(found) == 1 {
			err := os.WriteFile(filepath.Join(found[0], "duckdb_temp_storage_DEFAULT-0.tmp"), []byte("rows"), 0o600)
			if err != nil {
				t.Error(err)
			}
		} else {
			t.Errorf("%v: found %q before the signal, want one folder", sig, found)
		}
		_ = cmd.Process.Signal(sig)
		_ = cmd.Wait()
		if status := cmd.ProcessState.Sys().(syscall.WaitStatus); status.Signal() != sig {
			t.Errorf("%v: ended with %v, want that signal", sig, cmd.ProcessState)
		}
		if got := folders(""); len(got) != 0 {
			t.Errorf("%v: left %q", sig, got)
		}
	}
}

// Under nohup a run goes on when the terminal is closed.
func TestRun_NohupIsRespected(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Windows has no nohup")
	}
	file, _ := pipeline{transform: "SELECT sum(sqrt(i)) AS n FROM range(1000000000000) r(i)"}.write(t)
	dir, log := t.TempDir(), &logFile{}
	cmd := exec.Command("sh", "-c", `trap "" HUP; exec "$0" run "$1"`, waddlerBin, file)
	cmd.Dir, cmd.Stderr = dir, log
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	}()
	log.waitFor(t, "running transform", 1)
	if err := cmd.Process.Signal(syscall.SIGHUP); err != nil {
		t.Fatal(err)
	}
	time.Sleep(200 * time.Millisecond)
	// Waddler removes this folder first when it stops.
	if found, err := filepath.Glob(filepath.Join(dir, ".waddler-spill-*")); err != nil || len(found) != 1 {
		t.Errorf("after the signal: found %q, error %v, want the folder of the run", found, err)
	}
}
