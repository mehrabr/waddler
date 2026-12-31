package source

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"errors"
	"fmt"
	"io"
	"os"
	"regexp"
	"strings"

	"github.com/klauspost/compress/zstd"
	"github.com/mehrabr/waddler/internal/config"
	"github.com/mehrabr/waddler/internal/engine"
	"github.com/mehrabr/waddler/internal/secret"
	"github.com/mehrabr/waddler/internal/sqlutil"
)

// Register makes a source available to the transform as a view named s.Name.
func Register(eng *engine.Engine, s config.Source) error {
	return named(s, register(eng, s))
}

// named adds the name of the source to an error. Only the functions that are called
// from outside this package do it, so that an error has the name once.
func named(s config.Source, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("source %q: %w", s.Name, err)
}

func register(eng *engine.Engine, s config.Source) error {
	switch s.Type {
	case "csv":
		return registerFile(eng, s, "read_csv")
	case "json":
		return registerFile(eng, s, "read_json_auto")
	case "parquet":
		return registerFile(eng, s, "read_parquet")
	case "postgres":
		return registerPostgres(eng, s)
	case "motherduck":
		return registerMotherDuck(eng, s)
	default:
		return fmt.Errorf("unknown type %q", s.Type)
	}
}

// Check finds mistakes in s without reading it: a missing file, a directory in
// place of a csv or json file, or an unset variable. Register reports the same
// errors, but only after the sources before s are read.
func Check(s config.Source) error {
	var err error
	switch s.Type {
	case "csv", "json", "parquet":
		err = checkPath(s)
	case "postgres":
		_, err = expandDSN(s)
	case "motherduck":
		_, err = secret.MotherDuckToken(s.Token)
	}
	return named(s, err)
}

// checkPath takes a path as a name, never as a pattern or an address.
func checkPath(s config.Source) error {
	info, err := os.Stat(s.Path)
	switch {
	case os.IsNotExist(err):
		return fmt.Errorf("file not found: %s", s.Path)
	case s.Type == "parquet" && err != nil:
		return fmt.Errorf("%s: %w", s.Path, err)
	case s.Type != "parquet" && err == nil && info.IsDir():
		return fmt.Errorf("%s: this is a directory; name one file", s.Path)
	}
	return nil
}

// wholeFile makes DuckDB choose column types from all rows. By default it reads
// the first 20480, and then changes later values that do not fit, without an
// error: 1.5 becomes 2 among whole numbers, and a date loses its time.
const wholeFile = ", sample_size = -1"

func registerFile(eng *engine.Engine, s config.Source, fn string) error {
	if err := checkPath(s); err != nil {
		return err
	}
	// The path is quoted as a literal so spaces / quotes in the path are safe.
	path := sqlutil.QuoteLiteral(escapeGlob(s.Path))
	args := path
	var found dashDates
	var formats string // of dates in JSON
	for key := range s.Options {
		if s.Type != "csv" && (s.Type != "json" || key != "dateformat" && key != "timestampformat") {
			return fmt.Errorf("option %q is not supported for %s", key, s.Type)
		}
	}
	info, err := os.Stat(s.Path)
	large := s.Type == "json" && info != nil && info.Size() > largeJSON
	var changed func() bool
	if large { // before the first read, to notice every change after it
		changed = fileChanged(s.Path)
	}
	switch s.Type {
	case "csv":
		args, err = checkCSV(eng, s.Path, path, s.Options)
	case "json":
		if found, err = checkJSON(s.Path); err == nil {
			formats, err = statedFormats(eng, s.Options)
		}
		args += wholeFile + formats
	}
	if err != nil {
		return fmt.Errorf("%s: %w", s.Path, err)
	}
	view := fmt.Sprintf("SELECT * FROM %s(%s)", fn, args)
	if err := eng.CreateView(s.Name, view); err != nil {
		return err
	}
	// A JSON source listed after a Postgres one keeps its view: see viewColumns.
	fix := large && !packedFile.MatchString(s.Path) && !strings.Contains(strings.ToLower(formats), "%z") && anyRowCount(eng, s.SQL) && endsLine(s.Path)
	if fix {
		attached, err := otherDatabases(eng)
		if err != nil {
			return err
		}
		fix = !attached
	}
	if !fix && len(found) == 0 && formats == "" {
		return nil
	}
	columns, err := viewColumns(eng, s.Name)
	if err != nil {
		return err
	}
	dates := jsonDates(eng, s.Path, path, formats, columns, found, s.Options)
	view = fmt.Sprintf("SELECT * FROM %s(%s%s)", fn, args, dates)
	fixed := false
	if fix {
		fixed, err = fixJSONTypes(eng, s.Name, path, formats+dates, columns)
		if err != nil {
			return err
		}
		if fixed {
			eng.OnChange(func() error {
				if !changed() {
					return nil
				}
				changed = func() bool { return false } // from now on DuckDB detects the types each time
				return named(s, eng.CreateView(s.Name, view))
			}, func() error {
				if changed() {
					return errChanged(s)
				}
				return nil
			})
		}
	}
	if !fixed && dates != "" { // also if DuckDB reads this file the same: the next may differ
		return eng.CreateView(s.Name, view)
	}
	return nil
}

// fileChanged returns a function that reports whether the file has changed since:
// another file has its name, or its size, time or first 64 KB differ. A file that is
// gone counts as changed, because it may have changed first, as a rotated log does.
func fileChanged(file string) func() bool {
	before, err := os.Stat(file)
	start, _ := fileStart(file)
	return func() bool {
		now, statErr := os.Stat(file)
		if err != nil || statErr != nil {
			return true
		}
		if !os.SameFile(before, now) || now.Size() != before.Size() || !now.ModTime().Equal(before.ModTime()) {
			return true
		}
		// The time can be the same if the file was written just before the first look.
		startNow, err := fileStart(file)
		return err != nil || !bytes.Equal(startNow, start)
	}
}

// escapeGlob makes DuckDB read data[1].csv as a name, not as a pattern. In a
// pattern a backslash splits folders, so [[-]], the range [ to ], stands for it.
func escapeGlob(path string) string {
	if !strings.ContainsAny(path, "[*?") {
		return path
	}
	return strings.NewReplacer("[", "[[]", "*", "[*]", "?", "[?]", `\`, "[[-]]").Replace(path)
}

var (
	errEmpty = errors.New("the file is empty")
	csvLine  = regexp.MustCompile(`CSV Error on Line: (\d+)`)
)

// Watch is called before Register. The check it returns is for after the last read
// of the source. It fails if another program has replaced a CSV file in between:
// DuckDB is told the column names and the format, so it would put new columns under
// old names, or find no rows, without an error. The start of the file shows this.
// A file that has only grown passes, because its start is the same.
func Watch(s config.Source) (check func() error) {
	if s.Type != "csv" {
		return func() error { return nil }
	}
	before, _ := fileStart(s.Path) // Register reports a file that cannot be read
	return func() error {
		if now, err := fileStart(s.Path); err == nil && !bytes.HasPrefix(now, before) {
			return errChanged(s)
		}
		return nil
	}
}

func errChanged(s config.Source) error {
	return named(s, fmt.Errorf("%s changed during the run; run the pipeline again", s.Path))
}

func fileStart(file string) ([]byte, error) {
	f, err := os.Open(file)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return io.ReadAll(io.LimitReader(f, 64<<10))
}

// DuckDB reads a small packed file on one thread, but not with the types written out.
var packedFile = regexp.MustCompile(`(?i)\.(gz|zst)$`)

// readEnds reads a whole file, unpacking gzip and zstd, and returns its first and
// last bytes that are not space, or 0. It fails if packed data is cut off or corrupt.
func readEnds(file string, each func([]byte)) (first, last byte, err error) {
	f, err := os.Open(file)
	if err != nil {
		return 0, 0, err
	}
	defer f.Close()
	buffered := bufio.NewReader(f)
	var r io.Reader = buffered
	if magic, _ := buffered.Peek(2); string(magic) == "\x1f\x8b" {
		if r, err = gzip.NewReader(buffered); err != nil {
			return 0, 0, fmt.Errorf("the gzip file is cut off or corrupt: %w", err)
		}
	} else if strings.HasSuffix(file, ".zst") {
		z, err := zstd.NewReader(buffered, zstd.WithDecoderMaxWindow(128<<20)) // as in DuckDB
		if err != nil {
			return 0, 0, err
		}
		defer z.Close()
		r = z
	}
	for buf := make([]byte, 1<<16); ; {
		n, err := r.Read(buf)
		each(buf[:n])
		text := bytes.TrimSpace(bytes.TrimPrefix(buf[:n], []byte("\ufeff")))
		if len(text) > 0 {
			if first == 0 {
				first = text[0]
			}
			last = text[len(text)-1]
		}
		if err == io.EOF {
			return first, last, nil
		}
		if err != nil {
			return 0, 0, fmt.Errorf("the file is cut off or corrupt: %w", err)
		}
	}
}
