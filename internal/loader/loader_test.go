package loader

import (
	"testing"

	"github.com/mehrabr/waddler/internal/engine"
)

// No test can reach MotherDuck, so a second local database stands in for it.
func TestWriteTo(t *testing.T) {
	eng, err := engine.New()
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()
	if err := eng.Exec("ATTACH ':memory:' AS remote"); err != nil {
		t.Fatal(err)
	}
	const target = `remote."my table"`
	for _, step := range []struct{ name, mode, sql, want string }{
		{"append creates the table", "append", "SELECT 1 AS id, 'a' AS note", "1a"},
		{"append matches columns by name", "append", "SELECT 'b' AS note, 2 AS id", "1a 2b"},
		{"append fills a missing column with null", "append", "SELECT 3 AS id", "1a 2b 3-"},
		{"replace is the default", "", "SELECT 4 AS id, 'd' AS note ORDER BY id", "4d"},
		{"replace changes the columns", "replace", "SELECT 'e' AS note, 5 AS id", "5e"},
	} {
		if err := writeTo(eng, target, step.mode, step.sql); err != nil {
			t.Fatalf("%s: %v", step.name, err)
		}
		got, err := eng.ScalarString("SELECT string_agg(id || coalesce(note, '-'), ' ' ORDER BY id) FROM " + target)
		if err != nil {
			t.Fatal(err)
		}
		if got != step.want {
			t.Errorf("%s: got %q, want %q", step.name, got, step.want)
		}
	}
	if err := writeTo(eng, target, "append", "SELECT 6 AS id, 1 AS extra"); err == nil {
		t.Error("an append with an unknown column succeeded")
	}
}
