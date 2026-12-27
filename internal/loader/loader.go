package loader

import (
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"time"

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
	switch out.Type {
	case "parquet":
		if err := ensureDir(out.Path); err != nil {
			return "", err
		}
		return out.Path, eng.ExportParquet(resultSQL, out.Path, out.Compression)
	case "csv":
		if err := ensureDir(out.Path); err != nil {
			return "", err
		}
		return out.Path, eng.ExportCSV(resultSQL, out.Path)
	case "motherduck":
		return writeMotherDuck(eng, out, resultSQL)
	case "quack":
		return writeQuack(eng, out, resultSQL)
	default:
		return "", fmt.Errorf("unknown output type %q", out.Type)
	}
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
	insert := func(insertSQL string) error { return eng.Exec(insertSQL) }
	if err := writeTo(eng, insert, target, out.Mode, resultSQL); err != nil {
		return "", fmt.Errorf("loader: motherduck: %w", err)
	}
	return fmt.Sprintf("motherduck:%s.%s", dbName, out.Table), nil
}

// writeQuack pushes the result to a DuckDB hub over the native Quack protocol
// (a `waddler hub`, or any quack_serve endpoint). This replaces the old
// hand-rolled HTTP relay: results are written with a real ATTACH + INSERT.
func writeQuack(eng *engine.Engine, out config.Output, resultSQL string) (string, error) {
	if err := eng.RequireDuckDB(1, 5, 3); err != nil {
		return "", fmt.Errorf("quack output: %w", err)
	}
	if out.Table == "" {
		return "", fmt.Errorf("quack output requires a 'table' field")
	}
	if out.URL == "" {
		return "", fmt.Errorf("quack output requires a 'url' field (e.g. quack:hub.example.com:9494)")
	}
	token, err := quackToken(out.Token)
	if err != nil {
		return "", fmt.Errorf("quack output: %w", err)
	}
	for _, stmt := range []string{"INSTALL quack", "LOAD quack"} {
		if err := eng.Exec(stmt); err != nil {
			return "", fmt.Errorf("loader: load quack extension: %w", err)
		}
	}
	alias := "quack_out"
	attachSQL := fmt.Sprintf("ATTACH %s AS %s (TYPE quack, TOKEN %s)",
		sqlutil.QuoteLiteral(out.URL), sqlutil.QuoteIdent(alias), sqlutil.QuoteLiteral(token))
	if err := eng.Exec(attachSQL); err != nil {
		return "", fmt.Errorf("loader: attach quack hub (check url and token): %w", err)
	}
	target := sqlutil.QuoteIdent(alias) + ".main." + sqlutil.QuoteIdent(out.Table)
	insert := func(insertSQL string) error {
		return insertWhole(eng, sqlutil.QuoteIdent(alias), sqlutil.QuoteIdent(out.Table), insertSQL, resultSQL)
	}
	if err := writeTo(eng, insert, target, out.Mode, resultSQL); err != nil {
		return "", fmt.Errorf("loader: quack: %w", err)
	}
	return fmt.Sprintf("%s/%s", out.URL, out.Table), nil
}

// execer is the part of *engine.Engine that writeTo needs.
type execer interface {
	Exec(query string, args ...any) error
	ScalarInt64(query string) (int64, error)
}

// writeTo writes resultSQL into an attached target table, in replace (default)
// or append mode. The result is wrapped in a subquery so a transform ending in
// ORDER BY / GROUP BY stays valid. insert runs the INSERT of an append.
func writeTo(eng execer, insert func(string) error, target, mode, resultSQL string) error {
	if mode == "append" {
		ensureSQL := fmt.Sprintf("CREATE TABLE IF NOT EXISTS %s AS SELECT * FROM (%s) AS _src WHERE 1=0", target, resultSQL)
		if err := createWithRetry(eng, ensureSQL); err != nil {
			return fmt.Errorf("ensure table: %w", err)
		}
		// Never retried: rows may have been written even if this fails.
		insertSQL := fmt.Sprintf("INSERT INTO %s BY NAME SELECT * FROM (%s) AS _src", target, resultSQL)
		if err := insert(insertSQL); err != nil {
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

// insertWhole runs an INSERT into an attached hub so that all rows land or none.
// Quack commits a long INSERT in blocks as they arrive, even inside a local
// transaction, so the transaction is opened on the hub. Its rows stay invisible
// if this process dies, but the hub keeps it open until it restarts. CREATE OR
// REPLACE needs none of this: Quack runs it in such a transaction already.
//
// Quack also sends a block again when the reply to it is lost, and the hub then
// adds its rows twice. So the rows are counted before the commit. A copy that
// arrives between the count and the commit is not noticed; that takes a hub that
// hung for longer than Quack waits for a reply.
func insertWhole(eng execer, hub, table, insertSQL, resultSQL string) error {
	onHub := func(sql string) error { return eng.Exec("CALL " + hub + ".query('" + sql + "')") }
	count := "SELECT * FROM " + hub + ".query(" + sqlutil.QuoteLiteral("SELECT count(*) FROM main."+table) + ")"
	if err := onHub("BEGIN TRANSACTION"); err != nil {
		return err
	}
	err := func() error {
		before, err := eng.ScalarInt64(count)
		if err != nil {
			return err
		}
		if err := eng.Exec(insertSQL); err != nil {
			return err
		}
		after, err := eng.ScalarInt64(count)
		if err != nil {
			return err
		}
		want, err := eng.ScalarInt64("SELECT count(*) FROM (" + resultSQL + ") AS _src")
		if err == nil && after-before != want {
			err = fmt.Errorf("the hub received %d rows instead of %d, probably because the network lost a reply; run this again",
				after-before, want)
		}
		return err
	}()
	if err != nil {
		_ = onHub("ROLLBACK") // fails if the hub is gone, and the transaction with it
		return fmt.Errorf("no rows were added: %w", err)
	}
	err = onHub("COMMIT")
	if err != nil && strings.Contains(err.Error(), "Failed to commit") { // such as when the table was replaced meanwhile
		return fmt.Errorf("no rows were added: %w", err)
	}
	if err != nil {
		return fmt.Errorf("the hub did not confirm the batch, so either all of its rows were added or none; "+
			"check the table before running this again: %w", err)
	}
	return nil
}

const createAttempts = 10

// createWithRetry runs a CREATE TABLE IF NOT EXISTS that copies no rows. When
// several clients create the same table at once, DuckDB fails all but one with
// a conflict; trying again finds the table once the winner has committed.
func createWithRetry(eng execer, createSQL string) error {
	for attempt := 1; ; attempt++ {
		err := eng.Exec(createSQL)
		if err == nil || attempt == createAttempts ||
			!strings.Contains(err.Error(), "write-write conflict on create") {
			return err
		}
		// Wait longer each time, by a random amount so clients spread out.
		time.Sleep(time.Duration(attempt) * (10 + rand.N[time.Duration](40)) * time.Millisecond)
	}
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

func quackToken(field string) (string, error) {
	if field != "" {
		return secret.Expand(field)
	}
	if tok := os.Getenv("WADDLER_QUACK_TOKEN"); tok != "" {
		return tok, nil
	}
	return "", fmt.Errorf("set the WADDLER_QUACK_TOKEN environment variable, or a token: ${VAR} field")
}
