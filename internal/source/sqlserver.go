package source

import (
	"net/url"
	"strings"

	_ "github.com/microsoft/go-mssqldb"

	"github.com/Friedrich-X/norto-connector/internal/config"
)

// sqlserverDSN baut die Adresse für go-mssqldb. SOURCE_HOST darf eine benannte Instanz enthalten (ax-sql\AX);
// dann ohne SOURCE_PORT über den SQL Browser.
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
		// Nur lesen, auch wenn die Datenbank in einer Availability Group liegt (dann geht es an ein lesbares Replikat).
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
