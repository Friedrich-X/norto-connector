package source

import (
	"net/url"
	"strings"

	_ "github.com/microsoft/go-mssqldb"

	"github.com/Friedrich-X/norto-connector/internal/config"
)

// sqlserverDSN builds the address for go-mssqldb. SOURCE_HOST may name an instance (ax-sql\AX);
// then leave SOURCE_PORT empty and the SQL Browser is used.
func sqlserverDSN(e config.Env) string {
	host, instance, _ := strings.Cut(e.Host, `\`)
	if e.Port != "" {
		host += ":" + e.Port
	} else if instance == "" {
		host += ":1433"
	}
	q := url.Values{
		"database": {e.Database},
		"app name": {"norto-connector"},
		// Read only; in an availability group this goes to a readable replica.
		"ApplicationIntent": {"ReadOnly"},
	}
	switch e.TLS {
	case "require":
		q.Set("encrypt", "true")
		q.Set("TrustServerCertificate", "true")
	case "verify":
		q.Set("encrypt", "true")
	case "off":
		q.Set("encrypt", "disable")
	}
	u := url.URL{Scheme: "sqlserver", User: url.UserPassword(e.User, e.Password), Host: host, RawQuery: q.Encode()}
	if instance != "" {
		u.Path = instance
	}
	return u.String()
}
