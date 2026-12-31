package loader

import (
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/mehrabr/waddler/internal/config"
	"github.com/mehrabr/waddler/internal/secret"
)

// Check finds some mistakes in out that make Write fail, so that they can be
// reported before any source is read: an unset token, a path that is a
// directory, and a parent folder that is a file. It only looks, and does not
// find a read-only folder.
func Check(out config.Output) error {
	if out.Type == "motherduck" {
		if _, err := secret.MotherDuckToken(out.Token); err != nil {
			return fmt.Errorf("motherduck output: %w", err)
		}
		return nil
	}
	if strings.HasPrefix(out.Path, "~") || strings.Contains(out.Path, ":") {
		return nil // Write resolves ~/, and DuckDB s3:// and file:
	}
	if info, err := os.Stat(out.Path); err == nil && info.IsDir() {
		return fmt.Errorf("loader: %s is a directory; name one file", out.Path)
	}
	// Look at the nearest parent that exists. Write creates the folders below it.
	dir := filepath.Dir(out.Path)
	info, err := os.Stat(dir)
	for err != nil && dir != filepath.Dir(dir) {
		dir = filepath.Dir(dir)
		info, err = os.Stat(dir)
	}
	if err == nil && !info.IsDir() {
		return fmt.Errorf("loader: create output dir: %w", &fs.PathError{Op: "mkdir", Path: dir, Err: syscall.ENOTDIR})
	}
	return nil
}
