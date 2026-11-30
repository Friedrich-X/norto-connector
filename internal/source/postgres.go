package source

import (
	"net/url"

	_ "github.com/jackc/pgx/v5/stdlib"

	"github.com/Friedrich-X/norto-connector/internal/config"
)

func postgresDSN(e config.Env) string {
	port := e.Port
	if port == "" {
		port = "5432"
	}
	mode := map[string]string{"require": "require", "verify": "verify-full", "off": "disable"}[e.TLS]
	q := url.Values{"sslmode": {mode}, "application_name": {"norto-connector"}}
	u := url.URL{Scheme: "postgres", User: url.UserPassword(e.User, e.Password), Host: e.Host + ":" + port, Path: "/" + e.Database, RawQuery: q.Encode()}
	return u.String()
}
