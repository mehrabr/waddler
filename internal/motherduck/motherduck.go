// Package motherduck connects DuckDB to MotherDuck, for sources and outputs.
package motherduck

import (
	"errors"
	"fmt"
	"strings"

	"github.com/mehrabr/waddler/internal/engine"
	"github.com/mehrabr/waddler/internal/secret"
	"github.com/mehrabr/waddler/internal/sqlutil"
)

// Attach attaches a MotherDuck database as alias, and returns the database's name:
// my_db if database is empty. The token comes from the (optional) ${VAR} field, or else
// from the MOTHERDUCK_TOKEN environment variable.
//
// The token is a setting, because DuckDB takes one in the address for a part of the
// database's name, and prints it. DuckDB accepts only one token in a run.
func Attach(eng *engine.Engine, database, alias, field string) (string, error) {
	token, err := secret.MotherDuckToken(field)
	if err != nil {
		return "", err
	}
	if database == "" {
		database = "my_db"
	}
	hide := func(err error) error { return errors.New(strings.ReplaceAll(err.Error(), token, "***")) }
	switch eng.MotherDuckToken {
	case "":
		for _, sql := range []string{"INSTALL motherduck", "LOAD motherduck", "SET motherduck_token = " + sqlutil.QuoteLiteral(token)} {
			if err := eng.Exec(sql); err != nil {
				return "", fmt.Errorf("set up motherduck: %w", hide(err))
			}
		}
		eng.MotherDuckToken = token
	case token:
	default:
		return "", errors.New("all motherduck sources and the output of a pipeline must use the same token")
	}
	if err := eng.Exec("ATTACH " + sqlutil.QuoteLiteral("md:"+database) + " AS " + sqlutil.QuoteIdent(alias)); err != nil {
		return "", fmt.Errorf("attach motherduck (check token and database name): %w", hide(err))
	}
	return database, nil
}
