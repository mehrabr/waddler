package engine

import (
	"database/sql"
	"fmt"
	"log/slog"
	"os"

	_ "github.com/duckdb/duckdb-go/v2"

	"github.com/mehrabr/waddler/internal/config"
	"github.com/mehrabr/waddler/internal/sqlutil"
)

type Engine struct {
	db                 *sql.DB
	spill              string // folder
	refresh, unchanged []func() error
}

// New opens an in-memory DuckDB instance.
func New() (*Engine, error) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		return nil, fmt.Errorf("engine: open duckdb: %w", err)
	}
	if err := db.Ping(); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("engine: connect to duckdb: %w", err)
	}
	e := &Engine{db: db, spill: newSpillFolder()}
	if err := e.Exec("SET temp_directory = " + sqlutil.QuoteLiteral(e.spill)); err != nil {
		_ = e.Close()
		return nil, fmt.Errorf("engine: set temp_directory: %w", err)
	}
	return e, nil
}

// Exec runs a statement. It deliberately does NOT include the SQL text in the
// error: connection strings and ATTACH statements can contain tokens, and the
// previous version leaked them into error output and logs. Callers add their
// own (non-sensitive) context.
func (e *Engine) Exec(query string, args ...any) error {
	if _, err := e.db.Exec(query, args...); err != nil {
		return fmt.Errorf("query failed: %w", err)
	}
	return nil
}

// OnChange adds functions for Refresh and Unchanged to call.
func (e *Engine) OnChange(refresh, unchanged func() error) {
	e.refresh, e.unchanged = append(e.refresh, refresh), append(e.unchanged, unchanged)
}

// Refresh is for before the transform. It brings views up to date with files that
// have changed since they were registered.
func (e *Engine) Refresh() error { return callAll(e.refresh) }

// Unchanged is for after the last read. It fails if a file has changed.
func (e *Engine) Unchanged() error { return callAll(e.unchanged) }

func callAll(functions []func() error) error {
	for _, f := range functions {
		if err := f(); err != nil {
			return err
		}
	}
	return nil
}

// CreateView registers selectSQL as a view. The view name is quoted, so a
// source named `x"; DROP ...` becomes a (harmless) quoted identifier instead of
// executable SQL.
func (e *Engine) CreateView(name, selectSQL string) error {
	return e.Exec(fmt.Sprintf("CREATE OR REPLACE VIEW %s AS %s", sqlutil.QuoteIdent(name), selectSQL))
}

// Materialize runs selectSQL once and stores the result in a temporary table,
// so the transform executes a single time regardless of how many validation
// rules run or what the output is. A semicolon or a comment may end selectSQL.
func (e *Engine) Materialize(name, selectSQL string) error {
	// The newline keeps a comment on the last line from hiding the bracket.
	return e.Exec(fmt.Sprintf(
		"CREATE OR REPLACE TEMP TABLE %s AS SELECT * FROM (%s\n) AS _waddler_src",
		sqlutil.QuoteIdent(name), trimSemicolon(selectSQL),
	))
}

// CountTable returns the row count of a materialized table.
func (e *Engine) CountTable(name string) (int64, error) {
	var n int64
	err := e.db.QueryRow(fmt.Sprintf("SELECT COUNT(*) FROM %s", sqlutil.QuoteIdent(name))).Scan(&n)
	return n, err
}

// RowCount returns how many rows a SELECT would produce. Retained for
// compatibility; the runner now materializes the result once and uses
// CountTable instead.
func (e *Engine) RowCount(selectSQL string) (int64, error) {
	var n int64
	return n, e.db.QueryRow(fmt.Sprintf("SELECT COUNT(*) FROM (%s) AS _waddler_src", selectSQL)).Scan(&n)
}

// ScalarInt64 runs a query expected to return a single integer (used by
// validation assertions).
func (e *Engine) ScalarInt64(query string) (int64, error) {
	var n int64
	return n, e.db.QueryRow(query).Scan(&n)
}

// ScalarString runs a query expected to return a single string value.
func (e *Engine) ScalarString(query string) (string, error) {
	var s string
	return s, e.db.QueryRow(query).Scan(&s)
}

// QueryRow runs a query expected to return exactly one row and scans its
// columns into dest.
func (e *Engine) QueryRow(query string, dest ...any) error {
	return e.db.QueryRow(query).Scan(dest...)
}

// ExportParquet writes selectSQL to a Parquet file. The path is quoted as a
// literal (so quotes/spaces are safe) and compression is checked against an
// allowlist so it cannot be used to inject SQL.
func (e *Engine) ExportParquet(selectSQL, outputPath, compression string) error {
	if err := config.CheckCompression(compression); err != nil {
		return err
	}
	if compression == "" {
		compression = "snappy"
	}
	return e.Exec(fmt.Sprintf(
		"COPY (%s) TO %s (FORMAT PARQUET, COMPRESSION %s)",
		selectSQL, sqlutil.QuoteLiteral(outputPath), compression,
	))
}

// ExportCSV writes selectSQL to a CSV file with a header row. compression is
// none, gzip or zstd.
func (e *Engine) ExportCSV(selectSQL, outputPath, compression string) error {
	return e.Exec(fmt.Sprintf(
		"COPY (%s) TO %s (FORMAT CSV, HEADER true, COMPRESSION %s)",
		selectSQL, sqlutil.QuoteLiteral(outputPath), compression,
	))
}

// Close ends DuckDB and removes the data it moved to disk.
func (e *Engine) Close() error {
	err := e.db.Close()
	if err := os.RemoveAll(e.spill); err != nil {
		slog.Warn("could not remove the folder for data that did not fit in memory", "path", e.spill, "err", err)
	}
	spillFolders.Delete(e.spill)
	return err
}
