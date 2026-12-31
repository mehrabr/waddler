# Working on waddler

waddler is a Go CLI that runs DuckDB pipelines described in YAML. Keep it small
enough to understand. `README.md` covers the pipeline format.

## Commands

You need the Go version in `go.mod` and a C compiler. Run from the repo root:

```bash
CGO_ENABLED=1 go build -o waddler ./cmd/waddler
go vet ./...
gofmt -l .    # should print nothing
CGO_ENABLED=1 go test -count=1 ./...
(cd examples && ../waddler run donor_report.yml)    # writes examples/output/
```

The tests need network access, because DuckDB downloads its postgres
extension. A plain `go test` skips tests whose tools are missing. To run them
all, as the pull request check does, install the Postgres client and server
programs (`psql`, `initdb`, `pg_ctl`) and start a Postgres that you
connect to as a superuser:

```bash
export WADDLER_TEST_POSTGRES_DSN="host=localhost port=5432 user=postgres dbname=postgres"
CGO_ENABLED=1 go test -count=1 -v ./... 2>&1 | tee /tmp/waddler-test.log
grep -e '^FAIL' -e '--- SKIP' /tmp/waddler-test.log    # should print nothing
```

## Merging

`.github/workflows/test.yml` builds, vets and runs every test on each pull
request and each push to `main`. A skipped test fails it. Merging releases
nothing: there are no tags, prebuilt binaries or deploys.

A second job runs `govulncheck` with the latest stable Go. It fails when waddler
can reach a known vulnerability in a Go dependency or the Go standard library,
even if the pull request did not cause it. The usual fix is to upgrade that
dependency. It does not scan the DuckDB engine or the extensions DuckDB
downloads, because they are not written in Go. To run it locally:

```bash
CGO_ENABLED=1 go run golang.org/x/vuln/cmd/govulncheck@v1.11.0 ./...
```

## Rules

- Never print a password, token or DSN, in errors or in logs. DuckDB errors can
  contain them. Tokens in YAML must be `${VAR}` references.
- Quote every name and value that goes into SQL with `internal/sqlutil`.
- SQL from a pipeline file runs only through `Engine.Materialize` and
  `Engine.Check`, which refuse a second statement. The driver runs all of them.
  This prevents accidents and simple tricks. It is not a sandbox.
- The transform runs once, into a temp table. The row count, checks and output
  read that table.
- Tests compare the values that come out, not only row counts or that a file
  exists. A bug fix comes with a test that fails without it.
- Put no real credentials in code, fixtures or logs.

## Verification map

| Surface | What the tests check | Can an agent check it alone? |
|---|---|---|
| CSV, JSON and Parquet files | Every value, read back without waddler. Uneven, empty and cut files fail. Late values keep their type. CSV options. One order of day and month for the dates of a file, and a warning when it is a guess or a JSON file has several. File names with `[`, `*` or `?` | Yes |
| Transform and checks | A semicolon or comment at the end, that only one reading statement runs, and that looking at the SQL first does not read a source again | Yes |
| Postgres source | Values, enums, schemas, connection forms, and that errors hide the password. No test covers composite columns | Yes, with a local Postgres and network access |
| `run`, `validate`, `sources` | Exit codes, messages, no output after a failure, Parquet compression names, misspelled keys, and that a killed run leaves no partial output | Yes |
| `serve` | Rejects a missing or invalid schedule. Runs do not overlap, the schedule goes on after a slow run, and a stuck run holds it for an hour. A silent Postgres server fails. No test drops the network during a read | Yes. A test uses `@every 1s` |
| MotherDuck source and output | Output config, replace and append against a local database, and that a token arrives (MotherDuck refuses a false one) and is not printed. No test reads or writes there | No, needs a real token and a database of its own |
