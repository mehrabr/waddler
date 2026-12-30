package loader

import (
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"

	"github.com/mehrabr/waddler/internal/config"
	"github.com/mehrabr/waddler/internal/engine"
	"github.com/mehrabr/waddler/internal/secret"
	"github.com/mehrabr/waddler/internal/sqlutil"
)

// Write sends the already-materialized result (resultSQL, e.g.
// `SELECT * FROM "_waddler_result"`) to the configured output and returns a
// human-readable description of where it went.
func Write(eng *engine.Engine, p *config.Pipeline, resultSQL string) (string, error) {
	out := p.Output
	if rest, ok := strings.CutPrefix(out.Path, "~/"); ok {
		home, err := os.UserHomeDir()
		if err != nil {
			return "", fmt.Errorf("loader: %w", err)
		}
		out.Path = filepath.Join(home, rest)
	}
	switch out.Type {
	case "parquet":
		if err := ensureDir(out.Path); err != nil {
			return "", err
		}
		return out.Path, replaceFile(out.Path, func(path string) error {
			return eng.ExportParquet(resultSQL, path, out.Compression)
		})
	case "csv":
		if err := ensureDir(out.Path); err != nil {
			return "", err
		}
		return out.Path, replaceFile(out.Path, func(path string) error {
			return eng.ExportCSV(resultSQL, path, csvCompression(out.Path))
		})
	case "motherduck":
		return writeMotherDuck(eng, out, resultSQL)
	default:
		return "", fmt.Errorf("unknown output type %q", out.Type)
	}
}

// replaceFile lets write fill a new file beside path, then renames it to path.
// So path never holds part of a result, even if waddler is killed or two runs
// write at once. The new file's name ends in .tmp, so *.csv does not match it.
func replaceFile(path string, write func(path string) error) error {
	// These cannot be renamed here: s3:// and other addresses, and /dev/stdout,
	// which can be a link to a log that others are writing.
	if strings.Contains(path, "://") || strings.HasPrefix(path, "file:") || strings.HasPrefix(path, "/dev/") {
		return write(path)
	}
	if _, err := os.Lstat(path); err == nil {
		real, err := filepath.EvalSymlinks(path)
		if err != nil {
			return write(path) // a link to a file that does not exist yet
		}
		path = real // keep a link, and replace the file that it names
	}
	if info, err := os.Stat(path); err == nil && !info.Mode().IsRegular() {
		return write(path) // such as a named pipe
	}
	tmp := fmt.Sprintf("%s.%08x.tmp", path, rand.Uint32())
	defer os.Remove(tmp) // does nothing after the rename
	if err := write(tmp); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		return fmt.Errorf("loader: %w", err)
	}
	return nil
}

// csvCompression follows the file name, as DuckDB does.
func csvCompression(path string) string {
	switch filepath.Ext(path) {
	case ".gz":
		return "gzip"
	case ".zst":
		return "zstd"
	}
	return "none"
}

func ensureDir(path string) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return fmt.Errorf("loader: create output dir: %w", err)
	}
	return nil
}

// writeMotherDuck writes the result to a MotherDuck cloud table. The ATTACH
// alias is "md_out_<table>" so it never collides with a source alias.
func writeMotherDuck(eng *engine.Engine, out config.Output, resultSQL string) (string, error) {
	if out.Table == "" {
		return "", fmt.Errorf("motherduck output requires a 'table' field")
	}
	token, err := motherduckToken(out.Token)
	if err != nil {
		return "", fmt.Errorf("motherduck output: %w", err)
	}
	dbName := out.Database
	if dbName == "" {
		dbName = "my_db"
	}
	alias := "md_out_" + out.Table
	conn := fmt.Sprintf("md:%s?motherduck_token=%s", dbName, token)
	attachSQL := fmt.Sprintf("ATTACH %s AS %s", sqlutil.QuoteLiteral(conn), sqlutil.QuoteIdent(alias))
	if err := eng.Exec(attachSQL); err != nil {
		return "", fmt.Errorf("loader: attach motherduck (check token and database name): %w", err)
	}

	target := sqlutil.QuoteIdent(alias) + "." + sqlutil.QuoteIdent(out.Table)
	if err := writeTo(eng, target, out.Mode, resultSQL); err != nil {
		return "", fmt.Errorf("loader: motherduck: %w", err)
	}
	return fmt.Sprintf("motherduck:%s.%s", dbName, out.Table), nil
}

// writeTo writes resultSQL into an attached target table, in replace (default)
// or append mode. The result is wrapped in a subquery so a transform ending in
// ORDER BY / GROUP BY stays valid.
func writeTo(eng *engine.Engine, target, mode, resultSQL string) error {
	if mode == "append" {
		ensureSQL := fmt.Sprintf("CREATE TABLE IF NOT EXISTS %s AS SELECT * FROM (%s) AS _src WHERE 1=0", target, resultSQL)
		if err := eng.Exec(ensureSQL); err != nil {
			return fmt.Errorf("ensure table: %w", err)
		}
		insertSQL := fmt.Sprintf("INSERT INTO %s BY NAME SELECT * FROM (%s) AS _src", target, resultSQL)
		if err := eng.Exec(insertSQL); err != nil {
			return fmt.Errorf("append: %w", err)
		}
		return nil
	}
	replaceSQL := fmt.Sprintf("CREATE OR REPLACE TABLE %s AS %s", target, resultSQL)
	if err := eng.Exec(replaceSQL); err != nil {
		return fmt.Errorf("write: %w", err)
	}
	return nil
}

func motherduckToken(field string) (string, error) {
	if field != "" {
		return secret.Expand(field)
	}
	if tok := os.Getenv("MOTHERDUCK_TOKEN"); tok != "" {
		return tok, nil
	}
	return "", fmt.Errorf("set the MOTHERDUCK_TOKEN environment variable, or a token: ${VAR} field")
}
