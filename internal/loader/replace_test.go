package loader

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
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
		if err := replaceFile(path, fill("inner")); err != nil {
			return err
		}
		wantFiles(t, dir, map[string]string{"out.csv": "inner"})
		return fill("outer")(p)
	})
	if err != nil {
		t.Fatal(err)
	}
	wantFiles(t, dir, map[string]string{"out.csv": "outer"})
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
