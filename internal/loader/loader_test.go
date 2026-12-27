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
			if err := writeTo(db, "t", tc.mode, "SELECT 1"); !errors.Is(err, tc.want) {
				t.Errorf("got error %v, want %v", err, tc.want)
			}
			if !reflect.DeepEqual(db.ran, tc.ran) {
				t.Errorf("ran %v, want %v", db.ran, tc.ran)
			}
		})
	}
}
