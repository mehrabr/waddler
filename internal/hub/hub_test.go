package hub_test

import (
	"bytes"
	"context"
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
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
	return startHubOn(t, dir, "localhost", port)
}

// startHubOn is startHub for a host that localhost can reach.
func startHubOn(t *testing.T, dir, host string, port int) *hubProc {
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
		"--listen", fmt.Sprintf("%s:%d", host, port),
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
		h.mustPush(t, "busy", "replace", "id,name\n10,seed\n")
		want := append([]string{`{"id":10,"name":"seed"}`}, h.appendAtOnce(t, "busy")...)
		h.expectRows(t, "busy", want...)
	})

	// Every client finds the table missing, so they race to create it.
	t.Run("eight appends at once to a new table all land", func(t *testing.T) {
		for round := 1; round <= 10; round++ {
			table := fmt.Sprintf("fresh_%d", round)
			h.expectRows(t, table, h.appendAtOnce(t, table)...)
			t.Logf("round %d: all 16 rows landed once", round)
		}
	})
}

// appendAtOnce starts eight clients together, each appending two rows, and
// returns the rows they should have added.
func (h *hubProc) appendAtOnce(t *testing.T, table string) []string {
	t.Helper()
	const writers = 8
	var want []string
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
			outs[i], errs[i] = h.push(dir, h.token, table, "append", rows)
		}()
	}
	close(start)
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Errorf("%s, writer %d: %v\n%s", table, i, err, outs[i])
		}
	}
	return want
}

func TestHub_DataSurvivesRestart(t *testing.T) {
	dir, port := t.TempDir(), freePort(t)

	first := startHub(t, dir, port)
	first.expectPrivateTokenFile(t)
	first.mustPush(t, "kept", "append", twoDonors)
	// A client that is still connected when the hub stops keeps the port busy
	// for a while. That must not block the restart.
	client, err := net.Dial("tcp", fmt.Sprintf("localhost:%d", port))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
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

// An append that is cut short must add all of its rows or none, whichever side
// stops. It is stopped at several moments, because machines differ in speed.
func TestHub_AppendIsAllOrNothing(t *testing.T) {
	const batch = 2_000_000
	for _, stops := range []string{"hub", "client"} {
		t.Run(stops, func(t *testing.T) {
			dir, port := t.TempDir(), freePort(t)
			h := startHub(t, dir, port)
			h.mustPush(t, "numbers", "replace", "id\n-1\n")
			input := filepath.Join(dir, "input.csv")
			writeFile(t, input, "id\n0\n", 0o600)
			pipeline := filepath.Join(dir, "big.yml")
			writeFile(t, pipeline, fmt.Sprintf(`name: hub-test-big
sources:
  - {name: input, type: csv, path: %q}
transform: SELECT range AS id FROM range(%d)
output: {type: quack, url: "quack:localhost:%d", table: numbers, mode: append}
`, input, batch, port), 0o600)

			rows, cut := 1, 0
			for _, delay := range []time.Duration{50, 200, 350, 500, 700, 1000, 1500} {
				client := exec.Command(waddlerBin, "run", pipeline)
				client.Env = append(os.Environ(), "WADDLER_QUACK_TOKEN="+h.token)
				if err := client.Start(); err != nil {
					t.Fatal(err)
				}
				time.Sleep(delay * time.Millisecond)
				if stops == "hub" {
					h.stop(t)
				} else {
					_ = client.Process.Kill() // it may have finished
				}
				err := client.Wait()
				if stops == "hub" {
					h = startHub(t, dir, port)
				}
				if err != nil {
					cut++
				}
				got := h.count(t, "numbers")
				if got != rows && got != rows+batch || err == nil && got != rows+batch {
					t.Fatalf("stopped after %dms (client: %v): %d rows, want %d or %d", delay, err, got, rows, rows+batch)
				}
				rows = got
			}
			if cut == 0 {
				t.Error("no append was cut short, so this proved nothing: make the batch larger")
			}
			// What a cut append leaves behind must not block the next one.
			h.mustPush(t, "numbers", "append", "id\n-2\n")
			if got := h.count(t, "numbers"); got != rows+1 {
				t.Errorf("%d rows after one more append, want %d", got, rows+1)
			}
		})
	}
}

// Quack sends a request again when its reply is lost. The hub then has
// the rows of that request twice, and the append must not keep them.
func TestHub_LostReplyAddsNoRowTwice(t *testing.T) {
	const batch = 10_000
	h := startHub(t, t.TempDir(), freePort(t))
	h.mustPush(t, "numbers", "replace", "id\n-1\n")
	rows, lost := 1, 0
	for drop := 1; ; drop++ {
		proxyPort, dropped := losingProxy(t, h.port, drop)
		dir := t.TempDir()
		input := filepath.Join(dir, "input.csv")
		writeFile(t, input, "id\n0\n", 0o600)
		out, err := runPipeline(dir, h.token, fmt.Sprintf(`name: hub-test-lost-reply
sources:
  - {name: input, type: csv, path: %q}
transform: SELECT range AS id FROM range(%d)
output: {type: quack, url: "quack:localhost:%d", table: numbers, mode: append}
`, input, batch, proxyPort))
		got := h.count(t, "numbers")
		size := dropped()
		t.Logf("lost the reply to request %d (%d bytes): %d rows added, client: %v", drop, size, got-rows, err)
		if got != rows && got != rows+batch || err == nil && got != rows+batch {
			t.Fatalf("%d rows, want %d or %d\n%s", got, rows, rows+batch, out)
		}
		rows = got
		if size == 0 { // the append needed fewer requests than this
			if err != nil {
				t.Fatalf("no reply was lost, but the append failed: %v\n%s", err, out)
			}
			break
		}
		if size > 10_000 { // a block of rows
			lost++
		}
	}
	if lost == 0 {
		t.Error("no request with rows lost its reply, so this proved nothing")
	}
}

// losingProxy forwards requests to a hub. The hub answers all of them, but the
// proxy cuts the connection instead of passing on reply number drop. dropped
// returns the size of that request, or 0 if there was none.
func losingProxy(t *testing.T, hubPort, drop int) (port int, dropped func() int) {
	t.Helper()
	var requests, size atomic.Int64
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := requests.Add(1)
		body, err := io.ReadAll(r.Body)
		if err != nil {
			panic(http.ErrAbortHandler)
		}
		resp, err := http.Post(fmt.Sprintf("http://localhost:%d%s", hubPort, r.URL.Path), r.Header.Get("Content-Type"), bytes.NewReader(body))
		if err != nil {
			panic(http.ErrAbortHandler)
		}
		defer resp.Body.Close()
		reply, err := io.ReadAll(resp.Body)
		if n == int64(drop) {
			size.Store(int64(len(body)))
		}
		if err != nil || n == int64(drop) {
			panic(http.ErrAbortHandler) // closes the connection without a reply
		}
		w.Header().Set("Content-Type", resp.Header.Get("Content-Type"))
		w.WriteHeader(resp.StatusCode)
		_, _ = w.Write(reply)
	}))
	t.Cleanup(proxy.Close)
	return proxy.Listener.Addr().(*net.TCPAddr).Port, func() int { return int(size.Load()) }
}

func (h *hubProc) count(t *testing.T, table string) int {
	t.Helper()
	output := filepath.Join(t.TempDir(), "count.csv")
	out, err := runPipeline(t.TempDir(), h.token, fmt.Sprintf(`name: hub-test-count
sources:
  - {name: remote, type: quack, url: "quack:localhost:%d", table: %s}
transform: SELECT count(*) AS n FROM remote
output: {type: csv, path: %q}
`, h.port, table, output))
	if err != nil {
		t.Fatalf("count %s: %v\n%s", table, err, out)
	}
	b, err := os.ReadFile(output)
	if err != nil {
		t.Fatal(err)
	}
	var n int
	if _, err := fmt.Sscanf(string(b), "n\n%d", &n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestHub_EmptyTokenFileBecomesPrivate(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "hub.token")
	writeFile(t, path, "", 0o644)
	reader, err := os.Open(path) // another user could hold this from before
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()

	h := startHub(t, dir, freePort(t))
	h.expectPrivateTokenFile(t)
	if b, err := io.ReadAll(reader); err != nil || len(b) > 0 {
		t.Errorf("a reader from before the token was written got %d bytes, err %v", len(b), err)
	}
	if left, _ := filepath.Glob(filepath.Join(dir, ".waddler-token-*")); len(left) > 0 {
		t.Errorf("temporary files left behind: %v", left)
	}
	h.mustPush(t, "pushed", "append", twoDonors)
	h.expectRows(t, "pushed", adaRow, zoeRow)
}

func TestHub_TokenFileLink(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("skipping: links need extra rights on Windows")
	}
	for _, name := range []string{"to an empty file", "to a missing file"} {
		t.Run(name, func(t *testing.T) {
			dir, secrets := t.TempDir(), t.TempDir()
			target := filepath.Join(secrets, "real.token")
			if name == "to an empty file" {
				writeFile(t, target, "", 0o644)
			}
			rel, err := filepath.Rel(dir, target)
			if err != nil {
				t.Fatal(err)
			}
			link := filepath.Join(dir, "hub.token")
			if err := os.Symlink(rel, link); err != nil {
				t.Fatal(err)
			}
			h := startHub(t, dir, freePort(t))
			h.expectPrivateTokenFile(t)
			if got, err := os.Readlink(link); err != nil || got != rel {
				t.Errorf("the link is now %q, err %v; want %q", got, err, rel)
			}
			if b, err := os.ReadFile(target); err != nil || strings.TrimSpace(string(b)) != h.token {
				t.Errorf("the link's target does not hold the token, err %v", err)
			}
		})
	}
}

func TestHub_ExistingTokenFileIsUnchanged(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("skipping: Windows has no Unix file modes")
	}
	const content = "  not-a-real-token\n\n"
	dir := t.TempDir()
	path := filepath.Join(dir, "hub.token")
	writeFile(t, path, content, 0o640)
	h := startHub(t, dir, freePort(t))
	expectFile(t, path, content, 0o640)
	if !strings.Contains(h.log(), "other users may have access") {
		t.Errorf("no warning about the file's mode:\n%s", h.log())
	}
	if strings.Contains(h.log(), "not-a-real-token") {
		t.Error("the log contains the token")
	}
}

// The hub must stop, not replace a token that it cannot read or serve with one
// that it cannot store.
func TestHub_TokenFileErrors(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("skipping: Windows has no Unix file modes")
	}
	for _, tc := range []struct {
		name, content     string
		fileMode, dirMode os.FileMode
		want              string
	}{
		{"unreadable file", "not-a-real-token\n", 0o200, 0o755, "read token file"},
		{"read-only folder", "", 0o644, 0o555, "write token file"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := trackInputs(); err != nil {
				t.Fatal(err)
			}
			dir, secrets := t.TempDir(), t.TempDir()
			path := filepath.Join(secrets, "hub.token")
			writeFile(t, path, tc.content, tc.fileMode)
			if err := os.Chmod(secrets, tc.dirMode); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { os.Chmod(secrets, 0o755) })

			args := []string{waddlerBin, "hub",
				"--db", filepath.Join(dir, "hub.duckdb"),
				"--listen", fmt.Sprintf("localhost:%d", freePort(t)),
				"--token-file", path}
			if os.Geteuid() == 0 { // root ignores file modes until it drops its capabilities
				args = append([]string{"setpriv", "--inh-caps=-all", "--bounding-set=-all"}, args...)
			}
			ctx, cancel := context.WithTimeout(context.Background(), readyTimeout)
			defer cancel()
			out, err := exec.CommandContext(ctx, args[0], args[1:]...).CombinedOutput()
			if ctx.Err() != nil {
				t.Error("the hub kept running")
			}
			var exit *exec.ExitError
			if !errors.As(err, &exit) || !strings.Contains(string(out), tc.want) ||
				!strings.Contains(string(out), "permission denied") {
				t.Errorf("want a failure with %q and permission denied, got %v\n%s", tc.want, err, out)
			}
			expectFile(t, path, tc.content, tc.fileMode)
		})
	}
}

// A pipe stands in for a device, which only root can create.
func TestHub_TokenFileNotRegular(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("skipping: Windows has no named pipes in folders")
	}
	if err := trackInputs(); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	pipe, link := filepath.Join(dir, "pipe"), filepath.Join(dir, "hub.token")
	if out, err := exec.Command("mkfifo", pipe).CombinedOutput(); err != nil {
		t.Fatalf("mkfifo: %v\n%s", err, out)
	}
	if err := os.Symlink(pipe, link); err != nil {
		t.Fatal(err)
	}
	go func() { // the hub's read waits for a writer, then finds nothing
		if w, err := os.OpenFile(pipe, os.O_WRONLY, 0); err == nil {
			w.Close()
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), readyTimeout)
	defer cancel()
	out, err := exec.CommandContext(ctx, waddlerBin, "hub",
		"--db", filepath.Join(dir, "hub.duckdb"),
		"--listen", fmt.Sprintf("localhost:%d", freePort(t)),
		"--token-file", link).CombinedOutput()
	if ctx.Err() != nil {
		t.Error("the hub kept running")
	}
	var exit *exec.ExitError
	if !errors.As(err, &exit) || !strings.Contains(string(out), "not a regular file") {
		t.Errorf("want a failure with \"not a regular file\", got %v\n%s", err, out)
	}
	if info, err := os.Lstat(pipe); err != nil || info.Mode().Type() != fs.ModeNamedPipe {
		t.Errorf("the pipe was replaced: %v, err %v", info, err)
	}
}

// writeFile creates a file with exactly this mode, whatever the umask is.
func writeFile(t *testing.T, path, content string, mode os.FileMode) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, mode); err != nil {
		t.Fatal(err)
	}
}

func expectFile(t *testing.T, path, content string, mode os.FileMode) {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if got := info.Mode().Perm(); got != mode {
		t.Errorf("%s has mode %o, want %o", path, got, mode)
	}
	if err := os.Chmod(path, 0o600); err != nil { // so that this test can read it
		t.Fatal(err)
	}
	if b, err := os.ReadFile(path); err != nil || string(b) != content {
		t.Errorf("the content of %s changed, err %v", path, err)
	}
}

func TestHub_GeneratedTokensDiffer(t *testing.T) {
	a := startHub(t, t.TempDir(), freePort(t))
	b := startHub(t, t.TempDir(), freePort(t))
	if a.token == b.token {
		t.Error("two hubs generated the same token")
	}
}

// The extension download goes to a proxy that never answers, which holds the hub
// in its startup until the signal arrives.
func TestHub_StopsDuringStartup(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("skipping: Windows has no SIGTERM")
	}
	if err := trackInputs(); err != nil {
		t.Fatal(err)
	}
	proxy, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer proxy.Close()
	downloading := make(chan struct{})
	go func() {
		if conn, err := proxy.Accept(); err == nil {
			defer conn.Close()
			close(downloading)
			<-t.Context().Done()
		}
	}()

	dir := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), readyTimeout)
	defer cancel()
	var out strings.Builder
	cmd := exec.CommandContext(ctx, waddlerBin, "hub",
		"--db", filepath.Join(dir, "hub.duckdb"),
		"--listen", fmt.Sprintf("localhost:%d", freePort(t)),
		"--token-file", filepath.Join(dir, "hub.token"))
	cmd.Stdout, cmd.Stderr = &out, &out
	// An empty home has no extension yet.
	cmd.Env = append(os.Environ(), "HOME="+dir, "HTTP_PROXY=http://"+proxy.Addr().String())
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	exited := make(chan error, 1)
	go func() { exited <- cmd.Wait() }()

	select {
	case <-downloading:
	case err := <-exited:
		t.Fatalf("hub exited before it was stopped: %v\n%s", err, out.String())
	}
	signaled := time.Now()
	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	if err := <-exited; err != nil {
		t.Fatalf("hub did not shut down cleanly on SIGTERM: %v\n%s", err, out.String())
	}
	if took := time.Since(signaled); took > 5*time.Second {
		t.Errorf("hub took %s to stop", took)
	}
}

func TestHub_PortInUse(t *testing.T) {
	lan := lanIP()
	for _, tc := range []struct{ name, running, second string }{
		{"same address", "localhost", "localhost"},
		{"all interfaces, then localhost", "0.0.0.0", "localhost"},
		{"localhost, then all interfaces", "localhost", "0.0.0.0"},
		{"one interface, then all interfaces", lan, "0.0.0.0"},
		{"localhost, then no host", "localhost", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.running == "" {
				t.Skip("skipping: this machine has no address besides loopback")
			}
			// Any server will do, so this needs no extension download. A hub is
			// covered by TestHub_SecondHubFails.
			l, err := net.Listen("tcp4", net.JoinHostPort(tc.running, "0"))
			if err != nil {
				t.Fatal(err)
			}
			defer l.Close()
			expectPortInUse(t, tc.second, l.Addr().(*net.TCPAddr).Port)
		})
	}
}

// DuckDB accepts hosts that Go cannot look up.
func TestHub_ListenForms(t *testing.T) {
	for _, host := range []string{"0", "127.1", "*"} {
		t.Run(host, func(t *testing.T) {
			h := startHubOn(t, t.TempDir(), host, freePort(t))
			h.mustPush(t, "reached", "append", twoDonors)
			h.expectRows(t, "reached", adaRow, zoeRow)
			if strings.Contains(h.log(), "does not answer") {
				t.Errorf("the hub could not reach itself:\n%s", h.log())
			}
		})
	}

	// Without a host, DuckDB binds only localhost, so a server on another
	// interface is not in the way.
	t.Run("no host", func(t *testing.T) {
		lan := lanIP()
		if lan == "" {
			t.Skip("skipping: this machine has no address besides loopback")
		}
		l, err := net.Listen("tcp4", net.JoinHostPort(lan, "0"))
		if err != nil {
			t.Fatal(err)
		}
		defer l.Close()
		h := startHubOn(t, t.TempDir(), "", l.Addr().(*net.TCPAddr).Port)
		h.mustPush(t, "reached", "append", twoDonors)
		h.expectRows(t, "reached", adaRow, zoeRow)
	})
}

func TestHub_SecondHubFails(t *testing.T) {
	h := startHub(t, t.TempDir(), freePort(t))
	expectPortInUse(t, "localhost", h.port)
	h.mustPush(t, "alive", "append", twoDonors) // the first hub is unharmed
	h.expectRows(t, "alive", adaRow, zoeRow)
}

// expectPortInUse starts a hub on a taken port. It must exit by itself, name
// the address, and leave no files behind.
func expectPortInUse(t *testing.T, host string, port int) {
	t.Helper()
	if err := trackInputs(); err != nil {
		t.Fatal(err)
	}
	dir, listen := t.TempDir(), fmt.Sprintf("%s:%d", host, port)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, waddlerBin, "hub", "--listen", listen,
		"--db", filepath.Join(dir, "hub.duckdb"),
		"--token-file", filepath.Join(dir, "hub.token")).CombinedOutput()
	if ctx.Err() != nil {
		t.Fatalf("the hub on %s was still running after 10s:\n%s", listen, out)
	}
	var exit *exec.ExitError
	if !errors.As(err, &exit) {
		t.Fatalf("want a non-zero exit, got %v\n%s", err, out)
	}
	if !strings.Contains(string(out), "cannot listen on "+listen) ||
		!strings.Contains(string(out), "already in use") {
		t.Errorf("the error does not say that %s is in use:\n%s", listen, out)
	}
	if files, err := os.ReadDir(dir); err != nil || len(files) > 0 {
		t.Errorf("the failed hub left files behind: %v %v", files, err)
	}
}

// lanIP returns an IPv4 address of this machine other than loopback, or "".
func lanIP() string {
	addrs, _ := net.InterfaceAddrs()
	for _, a := range addrs {
		if n, ok := a.(*net.IPNet); ok && !n.IP.IsLoopback() && n.IP.To4() != nil {
			return n.IP.String()
		}
	}
	return ""
}
