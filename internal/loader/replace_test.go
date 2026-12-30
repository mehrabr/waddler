package loader

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/mehrabr/waddler/internal/config"
)

func fill(content string) func(string) error {
	return func(path string) error { return os.WriteFile(path, []byte(content), 0o644) }
}

func wantFiles(t *testing.T, dir string, want map[string]string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		got, _ := os.ReadFile(filepath.Join(dir, e.Name()))
		if w, ok := want[e.Name()]; !ok || string(got) != w {
			t.Errorf("%s holds %q, want %q (expected: %v)", e.Name(), got, w, ok)
		}
	}
	if len(entries) != len(want) {
		t.Errorf("%d files, want %d", len(entries), len(want))
	}
}

func TestReplaceFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "out.csv")
	if err := replaceFile(path, fill("old")); err != nil {
		t.Fatal(err)
	}
	wantFiles(t, dir, map[string]string{"out.csv": "old"})

	// A failed write keeps the old file and removes its own.
	failed := errors.New("disk full")
	err := replaceFile(path, func(p string) error {
		_ = fill("par")(p)
		return failed
	})
	if !errors.Is(err, failed) {
		t.Errorf("error = %v", err)
	}
	wantFiles(t, dir, map[string]string{"out.csv": "old"})

	// A second run that starts and ends during the first does not touch its file.
	err = replaceFile(path, func(p string) error {
		if err := fill("outer")(p); err != nil {
			return err
		}
		if err := replaceFile(path, fill("inner")); err != nil {
			return err
		}
		if got, err := os.ReadFile(path); err != nil || string(got) != "inner" {
			t.Errorf("after the second run: %q, %v", got, err)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	wantFiles(t, dir, map[string]string{"out.csv": "outer"})
}

func TestReplaceFile_FailedRename(t *testing.T) {
	path := filepath.Join(t.TempDir(), "out.csv")
	err := replaceFile(path, func(p string) error {
		return errors.Join(fill("new")(p), os.Mkdir(path, 0o755))
	})
	if err == nil {
		t.Error("no error, but the output is not there")
	}
}

// These cannot be replaced by a rename, so the output goes straight to them.
func TestReplaceFile_WritesDirectly(t *testing.T) {
	// The folder stands for anything that is not a normal file, such as a named pipe.
	folder, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"s3://bucket/out.csv", "file:/tmp/out.csv", "/dev/stdout", folder} {
		if err := replaceFile(path, func(p string) error {
			if p != path {
				t.Errorf("%s: wrote to %s", path, p)
			}
			return errors.New("not written")
		}); err == nil {
			t.Errorf("%s: the error is lost", path)
		}
	}
}

// Write and DuckDB give these paths another meaning, so a file with such a name
// says nothing about them.
func TestCheck_AddressIsNotAPath(t *testing.T) {
	t.Chdir(t.TempDir())
	for name, path := range map[string]string{"~": "~/out.csv", "s3:": "s3://bucket/out.csv"} {
		if err := fill("")(name); err != nil {
			t.Fatal(err)
		}
		if err := Check(config.Output{Type: "csv", Path: path}); err != nil {
			t.Errorf("%s: %v", path, err)
		}
	}
}

func TestReplaceFile_KeepsLink(t *testing.T) {
	dir, linkDir := t.TempDir(), t.TempDir()
	link := filepath.Join(linkDir, "latest.csv")
	if err := fill("old")(filepath.Join(dir, "real.csv")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(dir, "real.csv"), link); err != nil {
		t.Fatal(err)
	}
	if err := replaceFile(link, fill("new")); err != nil {
		t.Fatal(err)
	}
	wantFiles(t, dir, map[string]string{"real.csv": "new"})
	if info, err := os.Lstat(link); err != nil || info.Mode()&os.ModeSymlink == 0 {
		t.Errorf("the link was replaced: %v %v", info, err)
	}
}

func TestReplaceFile_NewLinkTarget(t *testing.T) {
	dir, linkDir := t.TempDir(), t.TempDir()
	link := filepath.Join(linkDir, "latest.csv")
	if err := os.Symlink(filepath.Join(dir, "real.csv"), link); err != nil {
		t.Fatal(err)
	}
	if err := replaceFile(link, fill("new")); err != nil {
		t.Fatal(err)
	}
	wantFiles(t, dir, map[string]string{"real.csv": "new"})
}
