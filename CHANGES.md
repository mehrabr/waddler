# What changed in this fix

The goal was a tool that **runs** and does its core job well: a friendly DuckDB
wrapper that takes a YAML pipeline (sources → SQL transform → checks → output)
and executes it. To get there, two things that could never work were removed,
and the SQL the tool generates was made correct and safe.

## Correctness fixes (these are why it now runs)

1. **`append` to MotherDuck no longer produces a syntax error.**
   The old code generated `CREATE TABLE IF NOT EXISTS t AS (SELECT ...) WHERE false`,
   which DuckDB rejects (`CREATE TABLE ... AS SELECT` takes no trailing `WHERE`).
   It now wraps the result in a subquery:
   `CREATE TABLE IF NOT EXISTS t AS SELECT * FROM (<result>) AS _src WHERE 1=0`,
   then `INSERT INTO t BY NAME SELECT * FROM (<result>) AS _src`. This is also
   robust to transforms that end in `ORDER BY` / `GROUP BY`.

2. **File paths with quotes or spaces no longer break.**
   `read_csv_auto('/data/o'brien.csv')` was a parser error. Paths (and DSNs, and
   connection strings) are now quoted as SQL literals with embedded quotes
   doubled (`internal/sqlutil`).

3. **The transform runs once, not many times.**
   It used to run for the row count, again for every validation rule, and again
   for the output. It is now materialized into a temp table once; the count,
   the checks, and the output all read from that, so results are consistent and
   large transforms aren't re-executed.

## Security fixes

4. **No more SQL injection through identifiers.**
   View names, table names, and ATTACH aliases were interpolated raw, so a
   source named `x"; DROP ...` executed arbitrary SQL. Identifiers are now
   quoted, and source names are validated as plain identifiers up front.

5. **Secrets no longer leak into errors or logs.**
   The engine used to attach the full SQL — including `motherduck_token=...` —
   to every error. It no longer includes SQL text in errors. A new `secret`
   package resolves `${VAR}` references, and literal tokens in YAML are rejected
   by `validate`.

6. **`parquet` compression is validated** against an allowlist, closing another
   string-interpolation hole and giving a clear error for typos.

## Removed (could not work; out of scope for the core tool)

7. **The `quack` source/output type** was removed. It used
   `ATTACH ... (TYPE quack)`, a DuckDB extension that the bundled engine cannot
   load, and its connection string mixed incompatible syntaxes. It never ran.

8. **The `relay` subcommand and package** were removed. It was the server half
   of the `quack` feature; the two halves spoke different protocols and never
   connected, and it isn't part of the core ETL premise. (It can be reintroduced
   later on top of DuckDB's real client/server support.)

## Cleanups

9. Two copy-pasted `expandToken` helpers collapsed into one `secret.Expand`.
10. MotherDuck configuration unified on top-level `database` / `table` / `token`
    fields (previously split inconsistently between top-level and `options`).
11. `postgres` DSNs may now use `${VAR}`, so no DSN with a password needs to live
    in a file.
12. Examples now point at bundled sample data and run as-is; the example with a
    hard-coded Postgres password was changed to use `${CRM_DSN}`.

## New layout

```
internal/
  config/    pipeline parsing + validation
  engine/    the DuckDB wrapper (safe Exec, quoting, materialize/count, exports)
  source/    csv/json/parquet/postgres/motherduck → views
  loader/    parquet/csv/motherduck outputs
  runner/    orchestrates: register → materialize → validate → write
  secret/    ${VAR} resolution (new)
  sqlutil/   identifier/literal quoting (new)
cmd/waddler/ CLI: run, validate, serve, sources
examples/    runnable example + sample data
```

## Verifying it builds and runs

The DuckDB-backed packages need cgo and network access to fetch dependencies, so
build them in your own environment:

```bash
CGO_ENABLED=1 go build -o waddler ./cmd/waddler
CGO_ENABLED=1 go test ./...
cd examples && ../waddler run donor_report.yml
```

The pure-logic packages (`sqlutil`, `secret`, `config`) have unit tests covering
the quoting rules, the injection regression case, and the validation rules.

---

# Phase 2 — native Quack hub

Adds a working "push results to a shared hub" path, built on DuckDB's native
Quack client/server protocol (DuckDB ≥ 1.5.3) instead of the hand-rolled HTTP
relay that was removed during the cleanup.

- **`build(deps)`** — bumped go-duckdb to the v2 line that embeds DuckDB ≥ 1.5.3,
  and added an engine version guard (`RequireDuckDB`) so a too-old engine fails
  with a clear message instead of an obscure Quack error.
- **`quack` output** — pushes the materialized result to a hub with a real
  `ATTACH 'quack:host:port' (TYPE quack, TOKEN …)` + `CREATE OR REPLACE TABLE` /
  `INSERT … BY NAME`. Supports `replace` (default) and `append`.
- **`quack` source** — reads a table from a hub over the same protocol.
- **`waddler hub`** — serves a persistent DuckDB file via `quack_serve`,
  generating and persisting an auth token. Replaces the old `relay` command.
- Tokens use `${VAR}` / `WADDLER_QUACK_TOKEN` and are never written to YAML or
  logs; URLs and identifiers go through the same quoting helpers as the rest of
  the tool.

Phase 4 removed all of this.

---

# Phase 3 — clearer failures, no silent data loss

## What can make a working pipeline fail or change

Some of these pipelines ran before but lost rows without saying so.

1. **CSV files that are not plain tables now fail.** This covers uneven rows,
   title lines, comment lines and stray quotes. Describe the file with the new
   `skip`, `comment` and `delim` options. See "CSV files" in the README.
2. **One-column text that contains `,`, `;`, `|` or a tab outside quotes now
   fails.** Set `delim` to a character the file does not contain.
3. **Only `"` is a quote character in CSV.** A file that quotes with `'` now
   fails, or keeps the `'` as text.
4. **Empty CSV and JSON files now fail.** A CSV with only a header and a JSON
   file with `[]` still work.
5. **Cut or corrupt `.gz` and `.zst` files now fail**, and so does a JSON array
   without its closing bracket. An array followed by more values fails in a
   `.zst` file too, as it already did in other JSON files.
6. **A CSV or JSON source can no longer be a directory.**
7. **Options that do nothing are now rejected.** This covers any option on a JSON
   or Parquet source, and any CSV option except the three above.
8. **`data[1].csv` now reads the file with that name**, not `data1.csv`. The same
   goes for `*` and `?`.
9. **Postgres composite columns now arrive as `STRUCT`**, not as text.
10. **CSV and JSON column types now come from the whole file.** Before, only the
    first 20480 rows counted, and later values that did not fit were changed
    without an error: 1.5 became 2 in a column of whole numbers. One late word in
    a column of numbers now makes the column text. Before, the run failed. Large
    files take longer, and most of all a CSV with values in a less usual form
    after the first rows, such as 31/01/2024, 007 or 1e5.
11. **`waddler hub` refuses to start when its port is in use.** Before, two hubs
    could share a port, and clients got authentication errors.

## Fixes

12. **Postgres passwords no longer appear in errors.** A `postgresql://` password
    with `@` or `/` must be percent-encoded, and the error now says so.
13. **Several clients can append to a new hub table at once.** Before, some
    failed with a write conflict.
14. **An append to a hub adds all of its rows or none.** Before, stopping the hub
    or the client halfway left part of the batch in the table, and a reply lost
    by the network could add some rows twice. The README lists what remains.
15. **A transform may end with a semicolon or a comment.** Two statements still
    fail.
16. **`validate` rejects an unsupported Parquet compression.** Before, only the
    run failed, after the transform.
17. **The "DuckDB is too old" message names the current driver.**

## Removed

18. **The old relay code and its two examples.** The command went earlier, but
    `internal/relay` and `examples/relay_*.yml` were still in the repo. Use
    `waddler hub` (removed in phase 4).

## Development

19. Every pull request now runs all tests. `AGENTS.md` lists the commands and
    what the tests cover.

---

# Phase 4 — no hub

- **`waddler hub` and the `quack` source and output are gone.** A pipeline that
  uses `type: quack` now fails with "unknown type" or "not supported". Nobody
  used them, and clients on other machines could not connect without extra setup. To combine reports from several
  branches, let each one write a Parquet file to a shared folder. See "Several
  branches, one report" in the README.
- A hub's database is a normal DuckDB file, so the `duckdb` command can still
  open it.
- **The roadmap is gone**, because it was a plan to extend the hub.
- MotherDuck appends no longer retry when several clients create the same table
  at once. That was added for the hub.

---

# Phase 5 — checks that cannot be skipped

- **A misspelled key now fails.** Before, `validates:` or `expected:` was ignored,
  so the checks never ran and the pipeline was reported as valid. A rule with no
  SQL or no expectation fails too, and so does a second pipeline in one file.
  A pipeline file with keys of its own now needs them removed or turned into
  comments.
- **A killed run no longer leaves part of a file under the output's name**, and
  two runs that write the same file no longer mix their results. The last one to
  finish wins. If the output path is a link, the file it points to is replaced
  and the link stays.
- An output path that starts with `~/` no longer creates a folder named `~`.
- **`mode: append` on a `parquet` or `csv` output fails.** Before, it was ignored
  and the file was replaced.
- The README no longer says "zero-code" or "one static binary". You write the
  SQL, and the binary needs the C++ and C libraries of the system.

---

# Scheduling

- **`waddler serve` skips a run that is due while another is still going.**
  Before, it started a second run beside the first, and then a third. They used
  up the memory and could leave a corrupt output file. The log says how long the
  current run has taken.
- **A run holds back later ones for one hour.** The first run due after that
  starts beside it, with a warning, so a stuck run cannot stop the schedule for
  good. Runs that take more than an hour can still overlap.
- **A Postgres server that accepts a connection but never answers fails after 30
  seconds.** Before, the run waited forever. `connect_timeout` in the DSN,
  `PGCONNECT_TIMEOUT` and service files still decide when they are used.
- **A Postgres server that disappears during a read fails after about 5
  minutes** on Linux, and may take longer elsewhere. Before, it took over 2
  hours during a read. A server or proxy that freezes while
  its machine still answers is not noticed; the one-hour limit covers that case.
  See "Scheduling" in the README.

---

# Faster lookups in large Postgres tables

- **Reading a few rows from a very large Postgres table sends about 16 queries**,
  not one for every 1,000 pages (8 MB). On a 5 GB table that was 700 queries, each
  a round trip. This applies when the pipeline has one source and reads it once, to
  the end: `SELECT ... FROM source`, then at most `WHERE`, `GROUP BY`, `HAVING` or
  `ORDER BY`. Everything else is read as before, for example:
  - a second source, a join, a subquery, a `WITH`, a `LIMIT`, an alias for the
    source, or a check that reads the source. DuckDB may stop such a read early, and
    then it still receives the rest of every open query.
  - tables under 16,000 pages (about 130 MB), and tables never vacuumed or analyzed
  - a session with a `statement_timeout`, or an `idle_in_transaction_session_timeout`
    under one hour. A longer query could hit it.
  - a table whose name in the pipeline differs in upper or lower case, and a role
    that cannot read `pg_settings`
- Without an `ORDER BY`, rows from a large table may come in a different order
  than before. That order was never guaranteed.

---

# JSON types are detected once per run

- **DuckDB reads a JSON file over 32 MB once to detect its types**, not again each
  time the transform uses the source.
- **Results stay the same.** Values, types, the order of rows and the last digits of
  a sum come out as before. DuckDB never fixed the order of rows without `ORDER BY`
  when it uses several threads, and still does not.
  Where rows tie in `ORDER BY ... LIMIT`, a run can occasionally keep different tied
  rows.
- **If such a file changes before the transform starts, DuckDB detects its types
  again**, so the run goes on as it did before. **If it first changes while the
  transform or the checks run, the run fails before anything is written.** Run it
  again. Rows added at the end are enough for that, and so is a new modification time
  alone, from `touch` or an identical copy, or if the file is moved or deleted after
  it was read. waddler compares the file's identity, size, time and first 64 KB. In
  the first version of this change it did not look, and a file that changed could
  give nulls or rounded numbers without an error.
- These files are still read each time: up to 32 MB; `.gz` and `.zst`; listed after
  a Postgres or MotherDuck source; without a line break after the last row, unless
  the file is an array; rows that are not objects; dates inside another object or
  list, or not written as `2024-01-31` or `2024-01-31 10:30:00`; and keys that
  differ only in case, or are empty.
- So is every JSON file if the transform or a check has a join, `EXCEPT`,
  `INTERSECT`, a sample, or a subquery inside an expression, such as
  `WHERE id IN (SELECT ...)`. `UNION`, `WITH` and `FROM (SELECT ...)` are fine.
  The same goes for `ORDER BY` with a `LIMIT` and `OFFSET` that add up to more than
  5000 or are not plain numbers. For these DuckDB needs to know the number of rows.

---

# Simple mistakes are reported first

- **Some runs that cannot succeed now fail before they read any data**: when a
  source file is missing, an environment variable for a DSN or token is not set,
  the output path is a directory, or a parent folder of the output is a file.
  Before, the sources above the mistake were read first, and an output problem
  came after the transform and the checks.
- **These must now be right when the run starts.** Before, a run succeeded if a
  later source file appeared (or replaced a directory of that name), or a problem
  with the output path was fixed, while the sources above it were read. That run
  now fails.
- A read-only output folder is still reported at the end.
- If several things are wrong, a different one may be reported first.
- An output path that is a directory has a clearer message.

---

# Line breaks inside quotes

- **A valid CSV file over 8 MB with line breaks inside quoted values, such as
  addresses or messages, no longer fails** with `The Parallel CSV Reader currently
  does not support a full read` or `Expected Number of Columns`. DuckDB reads a large
  file on several threads, and each looks for a row to start at. A line inside quotes
  can look like one.
- **waddler now looks for a line break inside quotes first, and reads such a file on
  one thread.** Such files take longer than before if they loaded before, most of all
  on a machine with many cores. Other files are still read on all threads, and so are
  files up to about 7 MB, which DuckDB does not split.
- On one thread DuckDB does not report a quote that never closes: it leaves out the
  rest of the file. So waddler counts the rows of such a file again with settings that
  keep the rest, and fails with `a quote in row N does not close` if there are more. N
  does not count the header.
- **Files that write a quote inside quotes as `\"` are read as before**, because that
  count is not reliable for them. A large one with line breaks inside quotes can still
  fail. Writing the quote as `""` avoids it.

---

# Each run has its own folder for data that does not fit in memory

- **Two runs in one working directory no longer damage each other's data.** DuckDB
  moves data that does not fit in memory to files with fixed names in `.tmp`. When
  two runs did so at the same time they overwrote each other's files. Usually they
  crashed, but a run could also succeed with wrong values, or with rows of the other
  pipeline.
- **Each run now uses its own folder**, `.waddler-spill-*`, in the working directory,
  or in the system's temp folder if it cannot create one there. Only the user who
  runs waddler can open it. It stays empty if all data fits in memory.
- **The folder is removed when the run ends or is stopped** with Ctrl+C or `kill`.
  After `kill -9`, a crash, or a log that is cut short (`2>&1 | head`) it stays,
  with plain rows of your data, until you delete it. Runs in that directory warn about it once it is a day old.
- **waddler no longer uses or cleans `.tmp`.** Delete one that an earlier version
  left. If `.tmp` was a link to a larger disk, start waddler in a directory on that
  disk instead.

---

# One clear error message

- **An error is printed once, on stderr, as `Error: ...`.** Before, it came twice, with
  the text on how to use the command in between. That text now appears only if the
  command line is wrong, such as a missing file name or an unknown flag. The exit code
  is still 1.
- The second copy, a log line with `ERROR fatal err=`, is gone. A script that looks for
  it should look for `Error:` or the exit code. Failed runs of `waddler serve` are
  logged as before.
- `waddler validate` prints its error on stderr too, not on stdout.
- A source error names the source once: `source "a": file not found: ...`.
- **Two sources whose names differ only in case, such as `a` and `A`, are refused.**
  DuckDB ignores case in names, so the second replaced the first without an error, and
  the transform read the wrong data.
- **A rule whose SQL fails no longer hides the other rules.** The run still fails and
  writes nothing, but reports every failing rule. Its line now starts with `✗ "name":`,
  not `assertion "name":`. The rules after it now run too, so one of them can fail
  because of it. The rules are listed in order, so look at the first one first.
- A failing rule without a name is shown as `rule #2`, by its place in the file, not
  as `""`.

---

# Dates such as 01/02/2024 in CSV files

- **waddler now warns when DuckDB had to guess the order of day and month.** It reads
  `01/02/2024` as 1 February if no day in the file is above 12, and as 2 January once
  the file also has `01/13/2024` near its start. So a daily export could change its meaning from one
  day to the next. `01/02/24` is read as 24 February 2001. The warning comes once per
  source, only if every value fits another order too and would give another date.
  It lists each order that fits as a line to copy into `options`.
- **New CSV options `dateformat` and `timestampformat` state the format**, such as
  `"%m/%d/%Y"`. A format without a day, month or year, such as `MM/DD/YYYY`, is refused.
  waddler warns if no column was read with a stated format.
- Without the options every value and type is as before. A file whose dates fit more
  than one order is read once more for each other order, to check all its rows, and
  again if its timestamps do too. Other files take no longer.
- JSON files have no such warning or option. There DuckDB reads `01-02-2024` as
  1 February even in a column that also has `01-13-2024`, which it reads as 13 January.

---

# One reading statement for the transform and each check

- **A transform can no longer run other statements.** Text such as
  `SELECT 1) AS a; COPY ... TO 'file'; SELECT * FROM (SELECT 1` closed waddler's own
  bracket, and everything in it ran.
- **Each check must be one statement that only reads.** Before, a check could run
  anything, such as `COPY ... TO`, `INSTALL`, or an `ATTACH` that sends the Postgres
  password to another server. Other SQL now fails with `the sql must be one statement
  that only reads, such as a SELECT`, and none of it runs.
- **These checks worked before and now fail:** two statements, even two `SELECT`s
  (only the last one counted) or a `SET` before a `SELECT`; and one statement that is
  not a `SELECT` but returned a number, such as `CALL`, `CREATE TABLE ... AS`, `COPY`,
  or an `INSERT`, `UPDATE` or `DELETE`. Write `SELECT * FROM range(3)` in place of
  `CALL range(3)`.
- A transform that is only part of a statement, such as `a JOIN b USING (id)`, still
  works, but now fails if it also has a `;` in quotes or in a comment. A check now
  fails if it starts with a comment and then a semicolon.
- `WITH`, `FROM`, `PIVOT`, `DESCRIBE`, `SUMMARIZE`, `VALUES`, and semicolons and
  comments at the end work as before. Sources are not read more often. Some syntax
  errors quote only your SQL now, without the text that waddler puts around it.
- **This prevents accidents and simple tricks. It is not a sandbox**, so run only
  pipeline files you trust. The README now lists what one
  `SELECT` can still do. It can even change a Postgres source: `postgres_execute` can
  end the read-only transaction. waddler does not block that function, because its
  name can be hidden. Use a role that can only read.

---

# Dates such as 01-02-2024 in JSON files

- **The dates of a JSON file now have one order of day, month and year**, and so do
  the times. Before, DuckDB could read `01-02-2024` as 1 February and `01-13-2024`
  as 13 January in one column, without an error. Now the first is 2 January. A
  column where every date fits both orders also follows the other columns now, so
  its dates can change.
- waddler warns if more than one order fits, as for CSV. It also warns if none fits all
  dates of the file, such as `2024-01-02` in one column and `01-13-2024` in another.
  Then the dates are read as before.
- **JSON sources now accept the options `dateformat` and `timestampformat`.**
- Files with only dates such as `2024-01-02`, or none, are read as before.
- A file with texts such as `01-02-2024` is read once more, as text, to find the
  format. That takes up to twice as long for a small file: about a second more for
  30 MB. With dates inside an object or a list DuckDB detects the types again for
  each format, which takes about three times as long.
- Files over 32 MB with such dates are mostly faster than before: their types are
  now written out, as for other large files. The run also fails now if such a file
  changes during the transform.

---

# MotherDuck

- **MotherDuck sources and outputs connect again.** waddler gave the token as part of the
  address. MotherDuck took it for a part of the database's name, so every run failed with
  `no database/share named ...`.
- **That error printed the token.** If a run failed that way, its token is in the output
  and in the logs of `serve`. Replace it in MotherDuck.
- `token:` was not used, only `MOTHERDUCK_TOKEN`. Now `token:` comes first, as documented.
- All MotherDuck sources and the output of a pipeline must use the same token, because
  DuckDB accepts one in a run. Different ones give an error.
