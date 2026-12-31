package motherduck_test

import (
	"strings"
	"testing"

	"github.com/mehrabr/waddler/internal/engine"
	"github.com/mehrabr/waddler/internal/motherduck"
)

func newEngine(t *testing.T) *engine.Engine {
	t.Helper()
	eng, err := engine.New()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = eng.Close() })
	return eng
}

// No test has a real token. MotherDuck refuses this one, which shows that it arrives:
// without a token DuckDB waits a minute for a login in the browser.
func TestAttach_SendsTheTokenAndHidesIt(t *testing.T) {
	t.Setenv("MOTHERDUCK_TOKEN", "")
	t.Setenv("motherduck_token", "")
	t.Setenv("WADDLER_TEST_TOKEN", "not-a-real-token")
	_, err := motherduck.Attach(newEngine(t), "some_db", "a", "${WADDLER_TEST_TOKEN}")
	if err == nil || strings.Contains(err.Error(), "no token provided") || strings.Contains(err.Error(), "not-a-real-token") {
		t.Errorf("error = %v; want a refusal without the token", err)
	}
}

func TestAttach_OneTokenInARun(t *testing.T) {
	eng := newEngine(t)
	eng.MotherDuckToken = "first-token"
	t.Setenv("MOTHERDUCK_TOKEN", "second-token")
	_, err := motherduck.Attach(eng, "", "a", "")
	if err == nil || !strings.Contains(err.Error(), "must use the same token") || strings.Contains(err.Error(), "-token") {
		t.Errorf("error = %v", err)
	}
}

func TestAttach_EmptyToken(t *testing.T) {
	if _, err := motherduck.Attach(newEngine(t), "", "a", "${}"); err == nil || !strings.Contains(err.Error(), "empty token") {
		t.Errorf("error = %v", err)
	}
}
