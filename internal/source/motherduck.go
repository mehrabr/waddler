package source

import (
	"fmt"
	"os"

	"github.com/mehrabr/waddler/internal/config"
	"github.com/mehrabr/waddler/internal/engine"
	"github.com/mehrabr/waddler/internal/secret"
	"github.com/mehrabr/waddler/internal/sqlutil"
)

// registerMotherDuck reads from a MotherDuck cloud table. The ATTACH alias is
// "md_<source.name>" so two MotherDuck sources in one pipeline get distinct
// aliases. The token comes from the source's token: ${VAR} field, or the
// MOTHERDUCK_TOKEN environment variable.
func registerMotherDuck(eng *engine.Engine, s config.Source) error {
	if s.Table == "" {
		return fmt.Errorf("motherduck requires a 'table' field")
	}
	token, err := motherduckToken(s.Token)
	if err != nil {
		return err
	}
	dbName := s.Database
	if dbName == "" {
		dbName = "my_db"
	}
	alias := "md_" + s.Name
	conn := fmt.Sprintf("md:%s?motherduck_token=%s", dbName, token)
	attachSQL := fmt.Sprintf("ATTACH %s AS %s", sqlutil.QuoteLiteral(conn), sqlutil.QuoteIdent(alias))
	if err := eng.Exec(attachSQL); err != nil {
		return fmt.Errorf("attach motherduck (check token and database name): %w", err)
	}
	selectSQL := fmt.Sprintf("SELECT * FROM %s.%s", sqlutil.QuoteIdent(alias), sqlutil.QuoteIdent(s.Table))
	return eng.CreateView(s.Name, selectSQL)
}

// motherduckToken resolves a token from the (optional) ${VAR} field, falling
// back to the MOTHERDUCK_TOKEN environment variable.
func motherduckToken(field string) (string, error) {
	if field != "" {
		return secret.Expand(field)
	}
	if tok := os.Getenv("MOTHERDUCK_TOKEN"); tok != "" {
		return tok, nil
	}
	return "", fmt.Errorf("set the MOTHERDUCK_TOKEN environment variable, or a token: ${VAR} field")
}
