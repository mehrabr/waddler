package secret

import (
	"fmt"
	"os"
	"strings"
)

// Expand resolves ${VAR} references in s, returning the expanded string.
// Returns an error if any referenced environment variable is not set.
func Expand(s string) (string, error) {
	var missing string
	result := os.Expand(s, func(key string) string {
		val := os.Getenv(key)
		if val == "" && missing == "" {
			missing = key
		}
		return val
	})
	if missing != "" {
		return "", fmt.Errorf("environment variable %q is not set", missing)
	}
	return result, nil
}

// MotherDuckToken resolves a token from the (optional) ${VAR} field, falling
// back to the MOTHERDUCK_TOKEN environment variable.
func MotherDuckToken(field string) (string, error) {
	if field != "" {
		tok, err := Expand(field)
		if err == nil && strings.TrimSpace(tok) == "" { // as for ${}
			err = fmt.Errorf("the token: field gives an empty token")
		}
		return tok, err
	}
	if tok := os.Getenv("MOTHERDUCK_TOKEN"); tok != "" {
		return tok, nil
	}
	return "", fmt.Errorf("set the MOTHERDUCK_TOKEN environment variable, or a token: ${VAR} field")
}
