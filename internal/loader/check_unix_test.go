//go:build unix

package loader

import (
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/mehrabr/waddler/internal/config"
)

func TestCheck_Permissions(t *testing.T) {
	if os.Getuid() == 0 { // root can write anywhere, so run this test as another user
		cmd := exec.Command("/proc/self/exe", "-test.run=^TestCheck_Permissions$", "-test.v")
		cmd.Env = append(os.Environ(), "TMPDIR=/tmp")
		cmd.SysProcAttr = &syscall.SysProcAttr{Credential: &syscall.Credential{Uid: 65534, Gid: 65534}}
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("as another user: %v\n%s", err, out)
		}
		return
	}
	dir := t.TempDir()
	path := func(name string) string { return filepath.Join(dir, name) }
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(os.Mkdir(path("ro"), 0o755))
	must(os.Mkdir(path("rw"), 0o755))
	must(os.WriteFile(path("ro/writable"), []byte("old"), 0o666))
	must(os.WriteFile(path("rw/readonly"), []byte("old"), 0o444))
	must(os.Symlink(path("rw/readonly"), path("ro/link")))
	must(os.Symlink(path("rw/later"), path("ro/dangling")))
	must(syscall.Mkfifo(path("rw/pipe"), 0o666))
	must(os.Chmod(path("ro"), 0o555))
	t.Cleanup(func() { os.Chmod(path("ro"), 0o755) })
	past := time.Unix(1e9, 0)
	for _, name := range []string{"ro", "rw", "rw/readonly", "ro/writable"} {
		must(os.Chtimes(path(name), past, past))
	}

	cannotWrite := func(name string) string {
		return "loader: cannot write " + path(name) + ": its folder is not writable: permission denied"
	}
	for output, want := range map[string]string{
		path("ro/new"):      cannotWrite("ro/new"),
		path("ro/writable"): cannotWrite("ro/writable"), // DuckDB writes a new file beside it
		path("ro/a/b/new"):  "loader: create output dir: mkdir " + path("ro/a") + ": permission denied",
		path("ro/link"):     "", // where the new file goes depends on how links are replaced
		path("ro/dangling"): "",
		path("rw/readonly"): "", // replaced, not opened
		path("rw/new"):      "",
		path("rw/a/b/new"):  "",
		path("rw/pipe"):     "",
		"/dev/stdout":       "",
		"/dev/null":         "",
		"~/out.csv":         "",
		"s3://bucket/x.csv": "",
	} {
		got := ""
		if err := Check(config.Output{Type: "csv", Path: output}); err != nil {
			got = err.Error()
		}
		if got != want {
			t.Errorf("Check(%s) = %q, want %q", output, got, want)
		}
	}
	for _, name := range []string{"ro", "rw", "rw/readonly", "ro/writable"} {
		if info, err := os.Stat(path(name)); err != nil || !info.ModTime().Equal(past) {
			t.Errorf("Check touched %s: %v, %v", name, info, err)
		}
	}
}
