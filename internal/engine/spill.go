package engine

import (
	"fmt"
	"log/slog"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// DuckDB moves data that does not fit in memory to files with fixed names, so two
// runs that share a folder overwrite each other's data. Each engine gets its own.
// It is not inside .tmp, DuckDB's default: a DuckDB that created .tmp deletes
// everything in it when it ends.
const spillPrefix = ".waddler-spill-"

// spillFolders holds the paths that this process has created and not yet removed.
var spillFolders sync.Map

// newSpillFolder prefers the working directory, because the system's temp folder
// is often small or in memory. DuckDB would make the folder readable for everyone.
func newSpillFolder() string {
	old, _ := filepath.Glob(spillPrefix + "*")
	for _, path := range old {
		if info, err := os.Stat(path); err == nil && time.Since(info.ModTime()) > 24*time.Hour {
			slog.Warn("found an old folder with data of another run; delete it if that run has ended", "path", path)
		}
	}
	for _, parent := range []string{".", os.TempDir()} {
		if path, err := os.MkdirTemp(parent, spillPrefix+"*"); err == nil { // mode 0700
			spillFolders.Store(path, nil)
			return path
		}
	}
	// Only a run that needs the folder fails, when DuckDB cannot create it either.
	return fmt.Sprintf("%s%d", spillPrefix, rand.Uint64())
}

// RemoveSpillFolders is for a process that is about to be stopped by a signal.
func RemoveSpillFolders() {
	spillFolders.Range(func(path, _ any) bool {
		_ = os.RemoveAll(path.(string))
		return true
	})
}
