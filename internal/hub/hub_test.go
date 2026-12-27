package hub_test

import (
	"context"
	"encoding/csv"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/mehrabr/waddler/internal/engine"
)

// Nothing takes this long when it is healthy: a push needs about a second, or
// a few when eight run at once on two cores. The first start gets more time
// because it downloads an extension. clientTimeout is low enough that a push
// that always hangs fails the package before Go's 10-minute limit.
const (
	readyTimeout  = 90 * time.Second
	clientTimeout = 30 * time.Second
	stopTimeout   = 30 * time.Second
)

// waddlerBin is the binary under test, built once by TestMain.
var waddlerBin string

func TestMain(m *testing.M) { os.Exit(buildAndRun(m)) }

func buildAndRun(m *testing.M) int {
	dir, err := os.MkdirTemp("", "waddler-hub-test-")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer os.RemoveAll(dir)

	waddlerBin = filepath.Join(dir, "waddler")
	if runtime.GOOS == "windows" {
		waddlerBin += ".exe"
	}
	build := exec.Command("go", "build", "-o", waddlerBin, "../../cmd/waddler")
	if out, err := build.CombinedOutput(); err != nil {
		fmt.Fprintf(os.Stderr, "build waddler: %v\n%s", err, out)
		return 1
	}
	return m.Run()
}

// trackInputs stats everything the binary is built from. Go's test cache
// records only the files a test touches itself, not those used by go build, so
// without this it would reuse a pass after they change. It has no effect in
// TestMain, because recording starts in m.Run.
var trackInputs = sync.OnceValue(func() error {
	for _, name := range []string{"go.mod", "go.sum", "cmd", "internal"} {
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

// hubProc is a `waddler hub` running as a separate process.
type hubProc struct {
	dir   string // holds hub.duckdb, hub.token and hub.log
	port  int
	token string

	cmd     *exec.Cmd
	exited  chan struct{} // closed once the process has been reaped
	waitErr error         // valid after exited is closed
}

func (h *hubProc) path(name string) string { return filepath.Join(h.dir, name) }

func (h *hubProc) log() string {
	b, _ := os.ReadFile(h.path("hub.log"))
	return string(b)
}

func freePort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "localhost:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

// startHub starts a hub on dir and port and waits until it accepts
// connections. The hub is stopped when the test ends, however it ends.
func startHub(t *testing.T, dir string, port int) *hubProc {
	t.Helper()
	if err := trackInputs(); err != nil {
		t.Fatal(err)
	}
	h := &hubProc{dir: dir, port: port, exited: make(chan struct{})}

	// A `go test` timeout panics without running cleanups, so make sure the
	// hub is killed shortly before that can happen.
	ctx, cancel := context.WithCancel(context.Background())
	if deadline, ok := t.Deadline(); ok {
		ctx, cancel = context.WithDeadline(context.Background(), deadline.Add(-15*time.Second))
	}

	logFile, err := os.Create(h.path("hub.log"))
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	defer logFile.Close() // the child keeps its own handle

	h.cmd = exec.CommandContext(ctx, waddlerBin, "hub",
		"--db", h.path("hub.duckdb"),
		"--listen", fmt.Sprintf("localhost:%d", port),
		"--token-file", h.path("hub.token"))
	h.cmd.Stdout, h.cmd.Stderr = logFile, logFile
	if err := h.cmd.Start(); err != nil {
		cancel()
		t.Fatalf("start hub: %v", err)
	}
	go func() {
		h.waitErr = h.cmd.Wait()
		close(h.exited)
	}()
	t.Cleanup(func() {
		h.stop(t)
		cancel()
	})

	h.waitReady(t)
	token, err := os.ReadFile(h.path("hub.token"))
	if err != nil {
		t.Fatal(err)
	}
	h.token = strings.TrimSpace(string(token))
	if h.token == "" {
		t.Fatal("hub wrote an empty token file")
	}
	return h
}

func (h *hubProc) expectPrivateTokenFile(t *testing.T) {
	t.Helper()
	if runtime.GOOS == "windows" {
		return // no Unix file modes
	}
	info, err := os.Stat(h.path("hub.token"))
	if err != nil {
		t.Fatal(err)
	}
	if got := info.Mode().Perm(); got != 0o600 {
		t.Errorf("token file mode is %o, want 600", got)
	}
}

func (h *hubProc) waitReady(t *testing.T) {
	t.Helper()
	addr := fmt.Sprintf("localhost:%d", h.port)
	timeout := time.After(readyTimeout)
	for {
		// The banner says this process is serving, the dial that the port is
		// reachable. Either alone could be true too early.
		if strings.Contains(h.log(), "Quack hub serving") {
			if c, err := net.DialTimeout("tcp", addr, time.Second); err == nil {
				c.Close()
				return
			}
		}
		select {
		case <-h.exited:
			if networkUnreachable(h.log()) {
				if os.Getenv("WADDLER_TEST_REQUIRE_QUACK") == "1" {
					t.Fatalf("WADDLER_TEST_REQUIRE_QUACK=1, but the network for the quack extension download cannot be reached:\n%s", h.log())
				}
				t.Skipf("skipping: the network for the quack extension download cannot be reached (set WADDLER_TEST_REQUIRE_QUACK=1 to fail instead):\n%s", h.log())
			}
			t.Fatalf("hub exited before it was ready: %v\n%s", h.waitErr, h.log())
		case <-timeout:
			t.Fatalf("hub not ready after %s:\n%s", readyTimeout, h.log())
		case <-time.After(50 * time.Millisecond):
		}
	}
}

// networkUnreachable reports whether DuckDB failed to download an extension
// because it got no connection. An HTTP error such as 404 does not count: the
// server answered, so the request itself is wrong.
func networkUnreachable(log string) bool {
	return strings.Contains(log, "Failed to download extension") &&
		strings.Contains(log, "Could not establish connection")
}

// stop shuts the hub down with SIGTERM and kills it if that does not work. It
// always reaps the process, and is safe to call twice. The output is complete
// by then, so this is also where every hub is checked for a leaked token.
func (h *hubProc) stop(t *testing.T) {
	t.Helper()
	defer func() {
		if h.token != "" && strings.Contains(h.log(), h.token) {
			t.Error("the hub prints its token")
		}
	}()
	select {
	case <-h.exited:
		return
	default:
	}
	if err := h.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		_ = h.cmd.Process.Kill() // e.g. Windows has no SIGTERM
		<-h.exited
		return
	}
	select {
	case <-h.exited:
		if h.waitErr != nil {
			t.Errorf("hub did not shut down cleanly on SIGTERM: %v\n%s", h.waitErr, h.log())
		}
	case <-time.After(stopTimeout):
		_ = h.cmd.Process.Kill()
		<-h.exited
		t.Errorf("hub ignored SIGTERM for %s and was killed:\n%s", stopTimeout, h.log())
	}
}

// runPipeline runs `waddler run` on the YAML and returns its combined output.
func runPipeline(dir, token, yaml string) (string, error) {
	file := filepath.Join(dir, "pipeline.yml")
	if err := os.WriteFile(file, []byte(yaml), 0o600); err != nil {
		return "", err
	}
	ctx, cancel := context.WithTimeout(context.Background(), clientTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, waddlerBin, "run", file)
	// The last value wins, so this overrides any token in our own environment.
	cmd.Env = append(os.Environ(), "WADDLER_QUACK_TOKEN="+token)
	out, err := cmd.CombinedOutput()
	if ctx.Err() != nil {
		err = fmt.Errorf("waddler run took longer than %s", clientTimeout)
	}
	return string(out), err
}

// push sends CSV rows to a hub table. An empty mode leaves the field out.
func (h *hubProc) push(dir, token, table, mode, rows string) (string, error) {
	input := filepath.Join(dir, "input.csv")
	if err := os.WriteFile(input, []byte(rows), 0o600); err != nil {
		return "", err
	}
	yaml := fmt.Sprintf(`name: hub-test-push
sources:
  - {name: input, type: csv, path: %q}
transform: SELECT * FROM input
output:
  type: quack
  url: quack:localhost:%d
  table: %s
`, input, h.port, table)
	if mode != "" {
		yaml += "  mode: " + mode + "\n"
	}
	return runPipeline(dir, token, yaml)
}

func (h *hubProc) mustPush(t *testing.T, table, mode, rows string) {
	t.Helper()
	if out, err := h.push(t.TempDir(), h.token, table, mode, rows); err != nil {
		t.Fatalf("push to %s (mode %q): %v\n%s", table, mode, err, out)
	}
}

// pull reads a hub table through a quack source. Each row comes back as a JSON
// object, which shows column names, column order and nulls.
func (h *hubProc) pull(dir, token, table string) ([]string, string, error) {
	output := filepath.Join(dir, "output.csv")
	out, err := runPipeline(dir, token, fmt.Sprintf(`name: hub-test-pull
sources:
  - {name: remote, type: quack, url: "quack:localhost:%d", table: %s}
transform: SELECT to_json(remote)::VARCHAR AS row_json FROM remote ORDER BY row_json
output: {type: csv, path: %q}
`, h.port, table, output))
	if err != nil {
		return nil, out, err
	}
	f, err := os.Open(output)
	if err != nil {
		return nil, out, err
	}
	defer f.Close()
	records, err := csv.NewReader(f).ReadAll()
	if err != nil {
		return nil, out, err
	}
	if len(records) == 0 {
		return nil, out, errors.New("output has no header")
	}
	var rows []string
	for _, r := range records[1:] {
		rows = append(rows, r[0])
	}
	return rows, out, nil
}

func (h *hubProc) expectRows(t *testing.T, table string, want ...string) {
	t.Helper()
	got, out, err := h.pull(t.TempDir(), h.token, table)
	if err != nil {
		t.Fatalf("read %s: %v\n%s", table, err, out)
	}
	expectEqualRows(t, table, got, want)
}

func expectEqualRows(t *testing.T, table string, got, want []string) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("table %s:\n got:\n  %s\nwant:\n  %s",
			table, strings.Join(got, "\n  "), strings.Join(want, "\n  "))
	}
}

const (
	twoDonors = "id,name,amount\n1,Ada,10.5\n2,Zoë,20\n"
	adaRow    = `{"id":1,"name":"Ada","amount":10.5}`
	zoeRow    = `{"id":2,"name":"Zoë","amount":20.0}`
)

// The subtests share one hub and each use their own table.
func TestHub(t *testing.T) {
	h := startHub(t, t.TempDir(), freePort(t))

	t.Run("replace drops the old rows and columns", func(t *testing.T) {
		h.mustPush(t, "replaced", "replace", twoDonors)
		h.expectRows(t, "replaced", adaRow, zoeRow)
		h.mustPush(t, "replaced", "replace", "id,city\n7,Oslo\n")
		h.expectRows(t, "replaced", `{"id":7,"city":"Oslo"}`)
	})

	t.Run("replace is the default mode", func(t *testing.T) {
		h.mustPush(t, "defaulted", "", twoDonors)
		h.mustPush(t, "defaulted", "", "id,name,amount\n3,Lin,5.25\n")
		h.expectRows(t, "defaulted", `{"id":3,"name":"Lin","amount":5.25}`)
	})

	t.Run("append creates the table and keeps the old rows", func(t *testing.T) {
		h.mustPush(t, "appended", "append", twoDonors)
		h.expectRows(t, "appended", adaRow, zoeRow)
		// The columns are in another order: append matches them by name.
		h.mustPush(t, "appended", "append", "amount,name,id\n5.25,Lin,3\n")
		h.expectRows(t, "appended", adaRow, zoeRow, `{"id":3,"name":"Lin","amount":5.25}`)
	})

	t.Run("append with a missing column gives nulls", func(t *testing.T) {
		h.mustPush(t, "fewer", "replace", twoDonors)
		h.mustPush(t, "fewer", "append", "id,amount\n3,5.25\n")
		h.expectRows(t, "fewer", adaRow, zoeRow, `{"id":3,"name":null,"amount":5.25}`)
	})

	t.Run("append with an extra column fails and changes nothing", func(t *testing.T) {
		h.mustPush(t, "extra", "replace", twoDonors)
		out, err := h.push(t.TempDir(), h.token, "extra", "append",
			"id,name,amount,surprise\n3,Lin,5.25,x\n")
		var exit *exec.ExitError
		if !errors.As(err, &exit) {
			t.Fatalf("want a non-zero exit, got %v\n%s", err, out)
		}
		if !strings.Contains(out, "surprise") {
			t.Errorf("error does not name the extra column:\n%s", out)
		}
		h.expectRows(t, "extra", adaRow, zoeRow)
	})

	t.Run("wrong token is rejected and changes nothing", func(t *testing.T) {
		const wrong = "not-the-hub-token"
		h.mustPush(t, "guarded", "replace", twoDonors)

		attempts := map[string]func() (string, error){
			"replace": func() (string, error) {
				return h.push(t.TempDir(), wrong, "guarded", "replace", "id\n666\n")
			},
			"append": func() (string, error) {
				return h.push(t.TempDir(), wrong, "guarded", "append", "id\n666\n")
			},
			"read": func() (string, error) {
				_, out, err := h.pull(t.TempDir(), wrong, "guarded")
				return out, err
			},
		}
		for name, attempt := range attempts {
			out, err := attempt()
			var exit *exec.ExitError
			if !errors.As(err, &exit) {
				t.Errorf("%s: want a non-zero exit, got %v\n%s", name, err, out)
			}
			if !strings.Contains(out, "Authentication failed") {
				t.Errorf("%s: want an authentication error, got:\n%s", name, out)
			}
			if strings.Contains(out, wrong) {
				t.Errorf("%s: the output prints the token", name)
			}
		}
		h.expectRows(t, "guarded", adaRow, zoeRow)
	})

	t.Run("token file is readable only by its owner", func(t *testing.T) {
		h.expectPrivateTokenFile(t)
	})

	t.Run("eight appends at once all land", func(t *testing.T) {
		const writers = 8
		// The table exists first: this is about concurrent appends, not about
		// clients racing to create the table.
		h.mustPush(t, "busy", "replace", "id,name\n10,seed\n")
		want := []string{`{"id":10,"name":"seed"}`}

		outs, errs := make([]string, writers), make([]error, writers)
		start := make(chan struct{})
		var wg sync.WaitGroup
		for i := range writers {
			a, b := 11+2*i, 12+2*i
			want = append(want,
				fmt.Sprintf(`{"id":%d,"name":"w%d"}`, a, i),
				fmt.Sprintf(`{"id":%d,"name":"w%d"}`, b, i))
			dir := t.TempDir()
			rows := fmt.Sprintf("id,name\n%d,w%d\n%d,w%d\n", a, i, b, i)
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				outs[i], errs[i] = h.push(dir, h.token, "busy", "append", rows)
			}()
		}
		close(start)
		wg.Wait()
		for i, err := range errs {
			if err != nil {
				t.Errorf("writer %d: %v\n%s", i, err, outs[i])
			}
		}
		h.expectRows(t, "busy", want...)
	})
}

func TestHub_DataSurvivesRestart(t *testing.T) {
	dir, port := t.TempDir(), freePort(t)

	first := startHub(t, dir, port)
	first.expectPrivateTokenFile(t)
	first.mustPush(t, "kept", "append", twoDonors)
	first.stop(t)
	if c, err := net.DialTimeout("tcp", fmt.Sprintf("localhost:%d", port), time.Second); err == nil {
		c.Close()
		t.Fatal("something still listens on the hub's port after it stopped")
	}

	// Read the file without a hub, so this does not depend on the quack source.
	eng, err := engine.NewWithFile(filepath.Join(dir, "hub.duckdb"))
	if err != nil {
		t.Fatal(err)
	}
	stored, err := eng.ScalarString(
		"SELECT string_agg(to_json(kept)::VARCHAR, chr(10) ORDER BY id) FROM kept")
	if closeErr := eng.Close(); closeErr != nil {
		t.Fatal(closeErr)
	}
	if err != nil {
		t.Fatal(err)
	}
	expectEqualRows(t, "kept (on disk)", strings.Split(stored, "\n"), []string{adaRow, zoeRow})

	second := startHub(t, dir, port)
	if second.token != first.token {
		t.Error("the token changed across a restart, which locks out existing clients")
	}
	second.expectPrivateTokenFile(t) // the file existed before this start
	second.expectRows(t, "kept", adaRow, zoeRow)
	second.mustPush(t, "kept", "append", "id,name,amount\n3,Lin,5.25\n")
	second.expectRows(t, "kept", adaRow, zoeRow, `{"id":3,"name":"Lin","amount":5.25}`)
}

func TestHub_GeneratedTokensDiffer(t *testing.T) {
	a := startHub(t, t.TempDir(), freePort(t))
	b := startHub(t, t.TempDir(), freePort(t))
	if a.token == b.token {
		t.Error("two hubs generated the same token")
	}
}
