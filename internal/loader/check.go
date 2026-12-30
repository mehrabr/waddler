package loader

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/mehrabr/waddler/internal/config"
)

// Check finds, before any source is read, an output that Write is certain to
// fail on. It leaves the output and its folders as they are.
func Check(out config.Output) error {
	if out.Type == "motherduck" {
		if _, err := motherduckToken(out.Token); err != nil {
			return fmt.Errorf("motherduck output: %w", err)
		}
		return nil
	}
	path := out.Path
	if strings.HasPrefix(path, "~") || strings.Contains(path, ":") {
		return nil // DuckDB resolves ~/, s3:// and file:
	}

	// Find the folder that exists, and the first one that Write has to create.
	dir, missing := filepath.Dir(path), ""
	info, err := os.Stat(dir)
	for ; err != nil; info, err = os.Stat(dir) {
		if dir == filepath.Dir(dir) {
			return nil
		}
		dir, missing = filepath.Dir(dir), dir
	}
	if !info.IsDir() {
		return fmt.Errorf("loader: create output dir: %w", &fs.PathError{Op: "mkdir", Path: dir, Err: syscall.ENOTDIR})
	}
	if missing != "" {
		if err := denied(dir); err != nil {
			return fmt.Errorf("loader: create output dir: %w", &fs.PathError{Op: "mkdir", Path: missing, Err: err})
		}
		return nil
	}

	if info, err := os.Stat(path); err == nil && info.IsDir() {
		return fmt.Errorf("loader: %s is a directory; name one file", path)
	}
	if info, err := os.Lstat(path); err == nil && !info.Mode().IsRegular() {
		return nil // a link, a pipe or a device such as /dev/stdout
	}
	// An old file is replaced by a new one, so only the folder's permissions
	// count. Split, unlike Dir, keeps link/.. as it is, as DuckDB does.
	folder, _ := filepath.Split(path)
	if err := denied(folder + "."); err != nil {
		return fmt.Errorf("loader: cannot write %s: its folder is not writable: %w", path, err)
	}
	return nil
}

// denied returns why no file can be created in dir, or nil. noAccess can be
// wrong for a process with extra capabilities, so a real file has the last word.
func denied(dir string) error {
	if !noAccess(dir) {
		return nil
	}
	f, err := os.CreateTemp(dir, ".waddler-*.tmp")
	if err == nil {
		f.Close()
		os.Remove(f.Name())
	}
	for _, reason := range []error{syscall.EACCES, syscall.EROFS} {
		if errors.Is(err, reason) {
			return reason
		}
	}
	return nil
}
