# waddler

**A small runner for DuckDB pipelines.** Describe a pipeline in one YAML
file — sources, a SQL transform, optional data-quality checks, and an output —
and `waddler` runs it through an embedded DuckDB. You write the SQL. There is no
server and no orchestration.

```yaml
name: monthly-donor-report
sources:
  - name: donations
    type: csv
    path: data/donations_2024.csv
  - name: donors
    type: csv
    path: data/donors.csv
transform: |
  SELECT d.donor_id, dn.name, ROUND(SUM(d.amount), 2) AS total_donated,
         COUNT(*) AS donation_count,
         CASE WHEN SUM(d.amount) >= 1000 THEN 'major'
              WHEN SUM(d.amount) >= 100  THEN 'regular'
              ELSE 'small' END AS donor_tier
  FROM donations d JOIN donors dn USING (donor_id)
  WHERE d.amount > 0
  GROUP BY ALL ORDER BY total_donated DESC
output:
  type: parquet
  path: output/donor_report.parquet
```

```
waddler run donor_report.yml
✅ monthly-donor-report: 2 rows → output/donor_report.parquet in 22ms
```

## Install

Requires Go 1.25+ and a C compiler (DuckDB is embedded via cgo).

```bash
git clone https://github.com/mehrabr/waddler.git
cd waddler
CGO_ENABLED=1 go build -o waddler ./cmd/waddler
# optional: move it onto your PATH
sudo mv waddler /usr/local/bin/
```

## Quick start

The repo ships a runnable example and sample data:

```bash
cd examples
waddler run donor_report.yml
# writes output/donor_report.parquet
```

Inspect the result with the DuckDB CLI:

```bash
duckdb -c "SELECT * FROM 'output/donor_report.parquet'"
```

## Commands

```
waddler run <pipeline.yml>        Execute a pipeline once
waddler validate <pipeline.yml>   Check a pipeline file without running it
waddler serve <pipeline.yml>      Run on the pipeline's cron schedule (Ctrl+C to stop)
waddler sources                   List supported source and output types
```

## Pipeline reference

A pipeline file holds one pipeline, with up to seven top-level keys. A
misspelled key fails, so a check cannot be skipped by a typing mistake:

- **`name`** (required) — pipeline name, shown in logs and output.
- **`sources`** (required) — one or more inputs. Each becomes a view named after
  its `name`, which your transform queries directly. Names that differ only in
  case, such as `a` and `A`, are the same name in SQL, so they are refused.
- **`transform`** (required) — a single SQL `SELECT` over the source views. It
  may end with a semicolon or a comment. A second statement fails.
- **`validate`** (optional) — data-quality rules run before the output is
  written. If any fail, nothing is written.
- **`output`** (required) — where the result goes.
- **`description`** (optional) — a note for people. waddler does not use it.
- **`schedule`** (optional) — a cron expression for `waddler serve`.

### Sources

| type | required fields | notes |
|------|-----------------|-------|
| `csv` | `path` | local CSV; optional `options`: `skip`, `comment`, `delim`, `dateformat`, `timestampformat` (see below) |
| `json` | `path` | local JSON; optional `options`: `dateformat`, `timestampformat` (see below) |
| `parquet` | `path` | local Parquet |
| `postgres` | `dsn`, `table` | `dsn` may use `${VAR}`; optional `options.schema` (default `public`) |
| `motherduck` | `table` | `MOTHERDUCK_TOKEN` env or `token: ${VAR}`; optional `database` (default `my_db`). One token for the whole pipeline |

#### CSV files

Each source reads one file. Patterns such as `data/*.csv` and directories are
not supported.

Every row must have the same number of columns. A file with uneven rows, title
lines or comment lines fails. Describe such a file with `options`:

```yaml
sources:
  - name: donations
    type: csv
    path: data/export.csv
    options:
      skip: 2          # lines above the header
      comment: "#"     # one character
      delim: "\t"      # one character or \t
      dateformat: "%m/%d/%Y"                 # 01/02/2024 is 2 January
      timestampformat: "%m/%d/%Y %H:%M:%S"   # the same for dates with a time
```

- `skip` is the number of lines above the header.
- `comment` also cuts the rest of a line after the character, unless it is
  inside quotes.
- A file with one text column fails if the text has a `,`, `;`, `|` or tab
  outside quotes. Set `delim` to a character that the file does not contain.
- Only `"` is a quote character. A `'` is read as text.
- An empty file fails. A file with only a header loads with no rows.
- A `.csv.gz` or `.csv.zst` file that is cut off or corrupt fails.
- The run fails if another program replaces the file during it. Rows added at the
  end are usually fine, but the run can fail if they use quotes differently.
- State `dateformat` and `timestampformat` unless the file has dates such as
  2024-01-02. Without them DuckDB guesses the order from the values: it reads
  `01/02/2024` as 1 February if no day in the file is above 12, but as 2
  January if one of the first 2,000 rows is `01/13/2024`, and as text if only a
  later row is. It reads `01/02/24` as 24 February 2001, and `01/02/24 10:30`,
  without seconds, as 24 February of the year 1.
- The log has a warning when every value fits another order too. It names the
  file, the columns and the format that was used, and has lines to copy into
  `options`: `to_keep` for the same dates, and `to_change` for each other order
  that fits. There is no warning for the year 1.
- The formats use DuckDB's codes, such as `%d`, `%m`, `%b` (Jan), `%Y`, `%y`
  (two digits), `%H`, `%I` with `%p` (AM or PM), `%M` and `%S`. Each applies to
  all columns of the file. A column with a value that does not fit is not read
  with it, and is usually text. The log has a warning if no column was read
  with it. Use `%y` for years of two digits: `%Y` reads 24 as the year 24.
- Beside another `dateformat`, a column of dates such as `2024-01-02` becomes a
  timestamp at midnight, with a time zone if `timestampformat` is stated too. Beside another `timestampformat`, times such as
  `2024-01-02 03:04:05` get a time zone. With `%z` in the format, times are
  converted to UTC.
- Column types come from the whole file. One `n/a` in a column of numbers makes
  the whole column text. Add a `validate` rule if a column must be numeric.
- A column of whole numbers that also has decimals, or numbers of more than 19
  digits, keeps about 15 digits of each number.

#### JSON files

An empty file fails, and so does an array without its closing `]`. An empty
array, `[]`, loads with no rows and one column named `json`. Column types come from
the whole file. Parquet sources do not accept `options`.

- DuckDB finds dates such as `2024-01-02` and `01-02-2024` in JSON, also inside
  objects and lists. `01/02/2024` stays text, unless you state the format.
- State `dateformat` and `timestampformat` as for CSV. Each applies to all dates of
  the file. Others stay text, also `2024-01-02`; write `x::DATE` in the transform.
- Without them waddler uses the first format that fits all dates of the file: the
  year first (two digits), then the day, then the month. So `01-02-2024` is 1
  February, but 2 January if the file also has `01-13-2024`. Times with AM or PM
  have the month first, and other times the day. The log has a warning with lines
  to copy if more than one format fits.
- **If no format fits all dates of a file, DuckDB chooses one for each value.** It can
  read `01-02-2024` as 1 February and `01-13-2024` as 13 January in one column. The
  log then has a warning. State one format, and convert the other dates in the
  transform.

#### Postgres

- Passwords do not appear in error messages.
- A composite column arrives as a DuckDB `STRUCT`. Read a field with
  `(address).city`.
- In a `postgresql://` DSN, percent-encode a password that has `@` or `/`:
  write `%40` for `@` and `%2F` for `/`.

### Outputs

| type | required fields | notes |
|------|-----------------|-------|
| `parquet` | `path` | optional `compression`: snappy (default), zstd, gzip, lz4, uncompressed |
| `csv` | `path` | header row included |
| `motherduck` | `table` | `mode`: `replace` (default) or `append`; optional `database` |

A local file is written under a temporary name that ends in `.tmp`, then renamed.
A run that is killed can leave that `.tmp` file, but never a partial result under
the real name. Paths that start with `/dev/` or `file:` are written directly. A `.csv.gz` or `.csv.zst` path is compressed.

### Data that does not fit in memory

DuckDB moves such data to disk. Each run uses its own folder, `.waddler-spill-*`, in
the working directory, or in the system's temp folder if it cannot create one there.
The folder is removed when the run ends or is stopped with Ctrl+C. After `kill -9`, a
crash, or a log that is cut short (`2>&1 | head`) it stays until you delete it. It
holds rows of your data without encryption; only your user can open it.

### Validation

Each rule runs a SQL query that returns a single number and compares it to an
expectation. Use the `{transform}` placeholder to refer to the transform's
result:

```yaml
validate:
  - name: no negative totals
    sql: SELECT COUNT(*) FROM ({transform}) WHERE total_donated < 0
    expect: 0
  - name: at least one row
    sql: SELECT COUNT(*) FROM ({transform})
    expect_min: 1
```

The SQL must be one statement that only reads, such as a `SELECT`.

Supported checks: `expect` (exact), `expect_min`, `expect_max`. Each rule needs
at least one. All failing rules are reported together, and a rule whose SQL has an
error counts as failing.

### Run only files you trust

**A pipeline file is code.** Read a file from someone else before you run it, as you
would read a script. `transform` and `validate` accept only one reading statement
each. That prevents accidents and simple tricks, but **it is not a sandbox**. A single
`SELECT` can still:

- read any file that your user can read, such as a password file, and put it in
  the output
- open web addresses and other databases, and so send data, or a password in
  `PGPASSWORD`, to another server
- read the MotherDuck token, with `get_md_token()`
- write or replace some files
- **change your Postgres database**. waddler attaches it as read-only, but the
  function `postgres_execute` can get around that. Use a Postgres role that has
  no right to change anything.

The `output` can also replace any file that your user can write.

### Scheduling

```yaml
schedule: "0 6 * * *"   # daily at 6am
```

```bash
waddler serve pipeline.yml
```

If a run is still going when the next one is due, the next one is skipped, and
the log says so with the time the current run has taken:
`skipped this scheduled run: the previous run is still going running_for=2m0s`.

A run holds back later ones for one hour. The first one due after that starts
beside it, with a warning in the log, so that a stuck run does not stop the
schedule for good. This means that **runs can overlap when one takes more than an
hour**. They then share the memory and the output file. Set a schedule that
leaves enough time for the slowest run.

A Postgres server that stops answering ends the run with an error in most cases,
so the schedule goes on:

- A server that accepts a connection but never answers fails after 30 seconds,
  for each host in the DSN. Set `connect_timeout` in the DSN, or
  `PGCONNECT_TIMEOUT`, to change this.
- A server that disappears during a read, such as a dropped network, fails after
  about 5 minutes. Set `keepalives_idle`, `keepalives_interval`,
  `keepalives_count` and `tcp_user_timeout` in the DSN to change this. On systems
  other than Linux it can take longer.
- With a Postgres service file, none of these are added. Set them in that file.
- **Not covered:** a server or proxy that freezes during a read while its machine
  still answers. That run waits for as long as the freeze lasts. Later runs are
  skipped for up to an hour, and then start again. Restart `waddler` to clear the
  stuck run and its memory.

## Secrets

Never put credentials in a pipeline file. Reference an environment variable:

```yaml
sources:
  - name: customers
    type: postgres
    dsn: ${CRM_DSN}
    table: customers
```

```bash
export CRM_DSN="host=localhost dbname=crm user=readonly password=..."
export MOTHERDUCK_TOKEN="..."
waddler run pipeline.yml
```

`waddler` refuses literal tokens in YAML and never prints connection strings or
tokens in its own messages.

## Development

```bash
CGO_ENABLED=1 go test ./...     # run the test suite
go vet ./...
gofmt -l .                      # should print nothing
```

## License

MIT — see [LICENSE](LICENSE).

## Several branches, one report

Let each branch write one Parquet file to a shared or synced folder:

```yaml
output:
  type: parquet
  path: /shared/donor_report/north.parquet   # one name per branch
```

Then query the whole folder with DuckDB:

```sql
SELECT * FROM read_parquet('/shared/donor_report/*.parquet', union_by_name = true, filename = true);
```

There is no server, token or open port. Each run replaces the branch's own file,
so running it twice does not add rows twice. To keep older reports, change the
file name for each period.
