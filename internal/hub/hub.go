// Package hub serves a file-backed DuckDB database over DuckDB's native Quack
// protocol, so other waddler runs can push results to a shared "hub" with a
// `quack` output. It replaces the old hand-rolled HTTP relay: the transport,
// auth, and wire protocol are all DuckDB's, not ours.
package hub

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"time"

	"github.com/mehrabr/waddler/internal/engine"
	"github.com/mehrabr/waddler/internal/sqlutil"
)

type Config struct {
	DBPath    string // persistent DuckDB file the hub serves
	Listen    string // host:port to bind (e.g. 0.0.0.0:9494)
	TokenFile string // file holding the auth token (created on first start)
}

// Serve starts the Quack server and blocks until interrupted. The server runs
// in the background inside the DuckDB process, so once it has started we simply
// wait for a signal.
func Serve(cfg Config) error {
	// First of all, so that a signal always reaches eng.Close below.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := checkPortFree(cfg.Listen); err != nil {
		return err
	}
	eng, err := engine.NewWithFile(cfg.DBPath)
	if err != nil {
		return err
	}
	defer eng.Close()

	// In the background, because downloading the extension can take long and
	// must not hold up a stop.
	type result struct {
		listenURI string
		err       error
	}
	started := make(chan result, 1)
	go func() {
		uri, err := start(eng, cfg)
		started <- result{uri, err}
	}()
	select {
	case r := <-started:
		if r.err != nil {
			return r.err
		}
		slog.Info("quack hub serving", "db", cfg.DBPath, "listen", r.listenURI, "token_file", cfg.TokenFile)
		fmt.Printf("🦆 Quack hub serving %s\n", cfg.DBPath)
		fmt.Printf("   listen: %s\n", r.listenURI)
		fmt.Printf("   token : stored in %s (share it with clients as WADDLER_QUACK_TOKEN)\n", cfg.TokenFile)
		fmt.Printf("   Press Ctrl+C to stop.\n")
		<-ctx.Done()
	case <-ctx.Done():
		// Starting normally takes well under a second, and closing the database
		// halfway through can hang. Only a stuck download is cut off.
		select {
		case <-started:
		case <-time.After(2 * time.Second):
		}
	}
	fmt.Println("\nshutting down hub")
	return nil
}

// start loads the Quack extension, starts the server and returns the address it
// listens on.
func start(eng *engine.Engine, cfg Config) (string, error) {
	if err := eng.RequireDuckDB(1, 5, 3); err != nil {
		return "", fmt.Errorf("hub: %w", err)
	}
	for _, stmt := range []string{"INSTALL quack", "LOAD quack"} {
		if err := eng.Exec(stmt); err != nil {
			return "", fmt.Errorf("hub: load quack extension: %w", err)
		}
	}

	token, err := loadOrCreateToken(cfg.TokenFile)
	if err != nil {
		return "", err
	}

	addr := cfg.Listen
	if !strings.HasPrefix(addr, "quack:") {
		addr = "quack:" + addr
	}
	// Check again: the download above can take long enough for another hub to start.
	if err := checkPortFree(cfg.Listen); err != nil {
		return "", err
	}
	// allow_other_hostname lets clients reach the hub by something other than
	// localhost; token pins a stable auth token across restarts.
	call := fmt.Sprintf(
		"CALL quack_serve(%s, allow_other_hostname => true, token := %s)",
		sqlutil.QuoteLiteral(addr), sqlutil.QuoteLiteral(token),
	)
	var listenURI, url, authToken string
	if err := eng.QueryRow(call, &listenURI, &url, &authToken); err != nil {
		return "", fmt.Errorf("hub: start quack server: %w", err)
	}

	// quack_serve returns before its server thread is running, and closing the
	// database in that gap hangs forever. A reply means the thread is running.
	host, port := splitListen(cfg.Listen)
	if _, err := net.LookupHost(host); err != nil {
		host = "localhost" // a form only DuckDB knows, such as "*"
	}
	self := "http://" + net.JoinHostPort(host, port)
	client := http.Client{Transport: &http.Transport{DisableKeepAlives: true}, Timeout: 10 * time.Second}
	if resp, err := client.Get(self); err != nil {
		slog.Warn("quack hub does not answer yet", "url", self, "err", err)
	} else {
		resp.Body.Close()
	}
	return listenURI, nil
}

// checkPortFree returns an error if something already accepts connections where
// the hub would listen. DuckDB does not notice: it shares the port, and clients
// then reach either server at random.
//
// It connects instead of trying to bind, because binding also fails for a while
// after a hub stops, until its old connections are gone.
func checkPortFree(listen string) error {
	host, port := splitListen(listen)
	var ips []string
	if ip := net.ParseIP(host); ip != nil && ip.IsUnspecified() {
		// All interfaces: a server on any one of them is in the way.
		addrs, err := net.InterfaceAddrs()
		if err != nil {
			return fmt.Errorf("hub: list network addresses: %w", err)
		}
		for _, a := range addrs {
			if n, ok := a.(*net.IPNet); ok {
				ips = append(ips, n.IP.String())
			}
		}
	} else if ips, _ = net.LookupHost(host); len(ips) == 0 {
		return nil // DuckDB accepts more forms, such as "*" and "127.1": let it decide
	}

	for _, ip := range ips {
		target := net.JoinHostPort(ip, port)
		if conn, err := net.DialTimeout("tcp", target, time.Second); err == nil {
			conn.Close()
			return fmt.Errorf("hub: cannot listen on %s: %s is already in use", listen, target)
		}
	}
	return nil
}

// splitListen returns the host and port that DuckDB uses for a listen address.
func splitListen(listen string) (host, port string) {
	addr := strings.TrimPrefix(strings.TrimPrefix(listen, "quack:"), "//")
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		host, port = strings.Trim(addr, "[]"), "9494" // no port: Quack's default
	}
	if host == "" {
		host = "localhost" // what DuckDB binds for ":port"
	}
	return host, port
}

// loadOrCreateToken returns the token in path, generating and persisting a new
// one (0600) if the file is missing or empty. A file that holds a token is left
// as it is, mode included.
func loadOrCreateToken(path string) (string, error) {
	b, err := os.ReadFile(path)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return "", fmt.Errorf("hub: read token file: %w", err)
	}
	if tok := strings.TrimSpace(string(b)); tok != "" {
		if info, err := os.Stat(path); err == nil && runtime.GOOS != "windows" && info.Mode().Perm()&0o077 != 0 {
			slog.Warn("other users may have access to the hub token file", "file", path, "mode", info.Mode().Perm().String())
		}
		return tok, nil
	}
	buf := make([]byte, 24)
	if _, err := rand.Read(buf); err != nil {
		return "", fmt.Errorf("hub: generate token: %w", err)
	}
	tok := hex.EncodeToString(buf)
	if err := writePrivate(path, tok+"\n"); err != nil {
		return "", fmt.Errorf("hub: write token file %q: %w", path, err)
	}
	slog.Info("generated new hub token", "file", path)
	return tok, nil
}

// writePrivate replaces path with a file that only its owner can read. Writing
// into an existing file would keep its mode, and anyone who already has it open
// could read the new content whatever its mode is.
func writePrivate(path, content string) error {
	if info, err := os.Stat(path); err == nil && !info.Mode().IsRegular() {
		return errors.New("not a regular file") // such as a device, which must not be replaced
	}
	// Write where a link points, also if nothing is there yet, and keep the link.
	for {
		link, err := os.Readlink(path)
		if err != nil {
			break // not a link
		}
		if !filepath.IsAbs(link) {
			dir, err := filepath.EvalSymlinks(filepath.Dir(path))
			if err != nil {
				return err
			}
			link = filepath.Join(dir, link)
		}
		path = link
	}
	f, err := os.CreateTemp(filepath.Dir(path), ".waddler-token-*") // mode 0600
	if err != nil {
		return err
	}
	defer os.Remove(f.Name()) // fails once the file is renamed
	_, err = f.WriteString(content)
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	return os.Rename(f.Name(), path)
}
