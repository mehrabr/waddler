package engine_test

import (
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/mehrabr/waddler/internal/engine"
)

func newEngine(t *testing.T) (eng *engine.Engine, folder string) {
	t.Helper()
	eng, err := engine.New()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { eng.Close() })
	folder, err = eng.ScalarString("SELECT current_setting('temp_directory')")
	if err != nil {
		t.Fatal(err)
	}
	return eng, folder
}

// spill makes a table that does not fit in the memory limit.
func spill(eng *engine.Engine, who string) error {
	for _, setting := range []string{"SET threads = 2", "SET memory_limit = '60MB'"} {
		if err := eng.Exec(setting); err != nil {
			return err
		}
	}
	return eng.Materialize("result", "SELECT i, '"+who+"' AS who, hash(i) h, hash(i+1) h1, hash(i+2) h2 FROM range(4000000) t(i)")
}

// names lists a folder. A missing folder has the one name "missing".
func names(t *testing.T, dir string) string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if os.IsNotExist(err) {
		return "missing"
	} else if err != nil {
		t.Fatal(err)
	}
	var list []string
	for _, e := range entries {
		list = append(list, e.Name())
	}
	return strings.Join(list, " ")
}

func TestSpill_EachEngineHasItsOwnFolder(t *testing.T) {
	t.Chdir(t.TempDir())
	a, folderA := newEngine(t)
	b, folderB := newEngine(t)
	if folderA == folderB {
		t.Fatalf("both engines use %q", folderA)
	}
	for who, eng := range map[string]*engine.Engine{"A": a, "B": b} {
		if err := spill(eng, who); err != nil {
			t.Fatal(err)
		}
	}
	for _, folder := range []string{folderA, folderB} {
		if got := names(t, folder); !strings.Contains(got, "duckdb_temp_") {
			t.Errorf("%s has %q, want DuckDB's files", folder, got)
		}
		if info, err := os.Stat(folder); err != nil {
			t.Error(err)
		} else if runtime.GOOS != "windows" && info.Mode().Perm() != 0o700 {
			t.Errorf("%s has mode %o, want 700", folder, info.Mode().Perm())
		}
	}
	for who, eng := range map[string]*engine.Engine{"A": a, "B": b} {
		good, err := eng.ScalarInt64("SELECT count(DISTINCT i) FROM result WHERE who = '" + who +
			"' AND h = hash(i) AND h1 = hash(i+1) AND h2 = hash(i+2)")
		if err != nil || good != 4000000 {
			t.Errorf("%s: %d good rows, error %v, want 4000000", who, good, err)
		}
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	if got := names(t, "."); got != filepath.Base(folderB) {
		t.Errorf("after the first Close the working directory has %q, want %q", got, folderB)
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	if got := names(t, "."); got != "" {
		t.Errorf("after both are closed the working directory has %q", got)
	}
}

func TestSpill_NothingIsWrittenWithoutNeed(t *testing.T) {
	t.Chdir(t.TempDir())
	eng, folder := newEngine(t)
	if err := eng.Materialize("result", "SELECT 7"); err != nil {
		t.Fatal(err)
	}
	if got := names(t, "."); got != filepath.Base(folder) {
		t.Errorf("the working directory has %q, want only %q", got, folder)
	}
	if got := names(t, folder); got != "" {
		t.Errorf("the folder has %q, want nothing", got)
	}
	eng.Close()
	if got := names(t, "."); got != "" {
		t.Errorf("after Close the working directory has %q", got)
	}
}

func TestSpill_OldFolderIsReportedAndKept(t *testing.T) {
	t.Chdir(t.TempDir())
	const old, recent = ".waddler-spill-1", ".waddler-spill-2"
	for _, dir := range []string{old, recent} {
		if err := os.Mkdir(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "rows"), nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	past := time.Now().Add(-25 * time.Hour)
	if err := os.Chtimes(old, past, past); err != nil {
		t.Fatal(err)
	}
	var log strings.Builder
	before := slog.Default()
	defer slog.SetDefault(before)
	slog.SetDefault(slog.New(slog.NewTextHandler(&log, nil)))
	eng, _ := newEngine(t)
	eng.Close()
	if got := log.String(); strings.Count(got, "level=WARN") != 1 || !strings.Contains(got, "path="+old+"\n") {
		t.Errorf("log is %q, want one warning that names %s", got, old)
	}
	for _, dir := range []string{old, recent} {
		if got := names(t, dir); got != "rows" {
			t.Errorf("%s has %q, want it unchanged", dir, got)
		}
	}
}

func TestSpill_WorkingDirectoryNotWritable(t *testing.T) {
	// A deleted directory refuses new files, for an administrator too.
	gone := filepath.Join(t.TempDir(), "gone")
	if err := os.Mkdir(gone, 0o700); err != nil {
		t.Fatal(err)
	}
	t.Chdir(gone)
	if err := os.Remove(gone); err != nil {
		t.Skip("this system keeps the working directory:", err)
	}

	temp := filepath.Join(t.TempDir(), "it's temp")
	if err := os.Mkdir(temp, 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("TMPDIR", temp)
	eng, folder := newEngine(t)
	if filepath.Dir(folder) != temp {
		t.Errorf("the folder is %q, want it in %q", folder, temp)
	}
	if err := spill(eng, "A"); err != nil {
		t.Error(err)
	}
	eng.Close()
	if got := names(t, temp); got != "" {
		t.Errorf("after Close the temp folder has %q", got)
	}

	// With no place at all, only a run that spills fails.
	t.Setenv("TMPDIR", filepath.Join(temp, "missing"))
	eng, _ = newEngine(t)
	if err := eng.Materialize("result", "SELECT 7"); err != nil {
		t.Error(err)
	}
	if err := spill(eng, "A"); err == nil || !strings.Contains(err.Error(), ".waddler-spill-") {
		t.Errorf("got %v, want an error that names the folder", err)
	}
}
