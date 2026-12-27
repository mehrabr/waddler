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
	nums []int64  // results of the counts, in order
}

func (f *fakeDB) ScalarInt64(query string) (int64, error) {
	if err := f.Exec(query); err != nil {
		return 0, err
	}
	n := f.nums[0]
	f.nums = f.nums[1:]
	return n, nil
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
	// begin, count before, insert, count after, count the result, commit or roll back
	all := strings.Fields("CALL SELECT INSERT SELECT SELECT CALL")
	at := func(step int, err error) []error { return append(make([]error, step), err) }
	for name, tc := range map[string]struct {
		errs []error
		nums []int64
		ran  []string
		want string
	}{
		"works":              {nil, []int64{5, 8, 3}, all, ""},
		"begin fails":        {at(0, fail), nil, []string{"CALL"}, "connection lost"},
		"first count fails":  {at(1, fail), nil, strings.Fields("CALL SELECT CALL"), "no rows were added: connection lost"},
		"insert fails":       {at(2, fail), []int64{5}, strings.Fields("CALL SELECT INSERT CALL"), "no rows were added: connection lost"},
		"second count fails": {at(3, fail), []int64{5}, strings.Fields("CALL SELECT INSERT SELECT CALL"), "no rows were added: connection lost"},
		"rows twice":         {nil, []int64{5, 9, 3}, all, "no rows were added: the hub received 4 rows instead of 3"},
		"commit is refused":  {at(5, errors.New("Failed to commit: Transaction conflict")), []int64{5, 8, 3}, all, "no rows were added: Failed to commit"},
		"commit fails":       {at(5, fail), []int64{5, 8, 3}, all, "either all of its rows were added or none"},
	} {
		t.Run(name, func(t *testing.T) {
			db := &fakeDB{errs: tc.errs, nums: tc.nums}
			err := insertWhole(db, "hub", "t", "INSERT INTO t", "SELECT 1")
			if (err == nil) != (tc.want == "") || err != nil && !strings.Contains(err.Error(), tc.want) {
				t.Errorf("got error %v, want %q", err, tc.want)
			}
			if !reflect.DeepEqual(db.ran, tc.ran) {
				t.Errorf("ran %v, want %v", db.ran, tc.ran)
			}
		})
	}
}
