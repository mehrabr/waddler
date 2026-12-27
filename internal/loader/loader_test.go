package loader

import (
	"errors"
	"reflect"
	"strings"
	"testing"
)

// fakeDB records statements and fails them with the queued errors, in order.
// The race against a real hub is covered in the hub package.
type fakeDB struct {
	errs []error
	ran  []string // the first word of each statement
}

func (f *fakeDB) Exec(query string, _ ...any) error {
	f.ran = append(f.ran, strings.Fields(query)[0])
	if len(f.errs) == 0 {
		return nil
	}
	err := f.errs[0]
	f.errs = f.errs[1:]
	return err
}

func TestWriteTo_RetriesOnlyCreateConflicts(t *testing.T) {
	createConflict := errors.New(`Catalog write-write conflict on create with "t"`)
	insertConflict := errors.New("Failed to append: Failed to commit: Transaction conflict")
	other := errors.New("Authentication failed")

	always := make([]error, 100)
	for i := range always {
		always[i] = createConflict
	}
	tenCreates := strings.Fields(strings.Repeat("CREATE ", 10))

	for _, tc := range []struct {
		name, mode string
		errs       []error
		ran        []string
		want       error
	}{
		{"no conflict", "append", nil, []string{"CREATE", "INSERT"}, nil},
		{"create conflicts twice", "append", []error{createConflict, createConflict},
			[]string{"CREATE", "CREATE", "CREATE", "INSERT"}, nil},
		{"create always conflicts", "append", always, tenCreates, createConflict},
		{"create fails otherwise", "append", []error{other}, []string{"CREATE"}, other},
		{"insert conflicts", "append", []error{nil, insertConflict},
			[]string{"CREATE", "INSERT"}, insertConflict},
		{"insert fails with the create conflict text", "append", []error{nil, createConflict},
			[]string{"CREATE", "INSERT"}, createConflict},
		{"replace conflicts", "replace", []error{createConflict}, []string{"CREATE"}, createConflict},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := &fakeDB{errs: tc.errs}
			insert := func(sql string) error { return db.Exec(sql) }
			if err := writeTo(db, insert, "t", tc.mode, "SELECT 1"); !errors.Is(err, tc.want) {
				t.Errorf("got error %v, want %v", err, tc.want)
			}
			if !reflect.DeepEqual(db.ran, tc.ran) {
				t.Errorf("ran %v, want %v", db.ran, tc.ran)
			}
		})
	}
}

func TestInsertWhole(t *testing.T) {
	fail := errors.New("connection lost")
	for name, tc := range map[string]struct {
		errs []error
		ran  []string
		want string
	}{
		"works":        {nil, []string{"CALL", "INSERT", "CALL"}, ""},
		"begin fails":  {[]error{fail}, []string{"CALL"}, "connection lost"},
		"insert fails": {[]error{nil, fail}, []string{"CALL", "INSERT", "CALL"}, "no rows were added: connection lost"},
		"commit is refused": {[]error{nil, nil, errors.New("Failed to commit: Transaction conflict")},
			[]string{"CALL", "INSERT", "CALL"}, "no rows were added: Failed to commit"},
		"commit fails": {[]error{nil, nil, fail}, []string{"CALL", "INSERT", "CALL"}, "either all of its rows were added or none"},
	} {
		t.Run(name, func(t *testing.T) {
			db := &fakeDB{errs: tc.errs}
			err := insertWhole(db, "hub", "INSERT INTO t")
			if (err == nil) != (tc.want == "") || err != nil && !strings.Contains(err.Error(), tc.want) {
				t.Errorf("got error %v, want %q", err, tc.want)
			}
			if !reflect.DeepEqual(db.ran, tc.ran) {
				t.Errorf("ran %v, want %v", db.ran, tc.ran)
			}
		})
	}
}
