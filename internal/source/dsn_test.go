package source

import (
	"os"
	"testing"
)

// The tests expect the default settings, so the caller's own must not apply.
func TestMain(m *testing.M) {
	for _, name := range []string{"PGCONNECT_TIMEOUT", "PGSERVICE"} {
		_ = os.Unsetenv(name)
	}
	os.Exit(m.Run())
}

func TestSilentServer(t *testing.T) {
	const noTimeout = "keepalives_idle='60' keepalives_interval='30' keepalives_count='8' tcp_user_timeout='300000' "
	const all = noTimeout + "connect_timeout='30' "
	for _, tt := range []struct{ name, dsn, env, value, want string }{
		{"keyword", "host=h password=p", "", "", all},
		{"uri", "postgresql://w:p@h1:1,h2:2/db", "", "", all},
		{"environment timeout", "host=h", "PGCONNECT_TIMEOUT", "5", noTimeout},
		{"keyword service", "service=crm", "", "", ""},
		{"uri service", "postgresql://h/db?service=crm", "", "", ""},
		{"environment service", "host=h", "PGSERVICE", "crm", ""},
		{"text in another value", `application_name='a service=\'x\''`, "", "", all},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if tt.env != "" {
				t.Setenv(tt.env, tt.value)
			}
			conn, _, err := splitDSN(tt.dsn)
			if err != nil {
				t.Fatal(err)
			}
			if got := silentServer(conn); got != tt.want {
				t.Errorf("added %q, want %q", got, tt.want)
			}
		})
	}
}
