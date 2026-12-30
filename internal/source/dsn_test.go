package source

import "testing"

func TestSilentServer(t *testing.T) {
	const keepalives = "keepalives_idle='60' keepalives_interval='30' keepalives_count='8' "
	const all = "connect_timeout='30' " + keepalives
	for _, tt := range []struct{ name, dsn, env, value, want string }{
		{"keyword", "host=h password=p", "", "", all},
		{"uri", "postgresql://w:p@h/db", "", "", all},
		{"several hosts", "postgresql://w:p@h1:1,h2:2/db", "", "", all},
		{"keyword timeout", "host=h connect_timeout = '5'", "", "", keepalives},
		{"uri timeout", "postgresql://h/db?connect_timeout=5", "", "", keepalives},
		{"no timeout wanted", "connect_timeout=0", "", "", keepalives},
		{"some keepalives", "keepalives_idle=7 keepalives_count=9", "", "", "connect_timeout='30' keepalives_interval='30' "},
		{"environment timeout", "host=h", "PGCONNECT_TIMEOUT", "5", keepalives},
		{"keyword service", "service=crm", "", "", ""},
		{"uri service", "postgresql://h/db?service=crm", "", "", ""},
		{"environment service", "host=h", "PGSERVICE", "crm", ""},
		{"text in another value", `application_name='a connect_timeout=\'5\' service=\'x\''`, "", "", all},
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
