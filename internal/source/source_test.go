package source

import (
	"context"
	"database/sql"
	"strings"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/mssql"
	"github.com/testcontainers/testcontainers-go/modules/postgres"

	"github.com/Friedrich-X/norto-connector/internal/config"
)

// Je Treiber gegen einen echten Datenbank-Container: View anlegen, Login nur mit Leserecht, über Source lesen.

func TestSQLServer(t *testing.T) {
	if testing.Short() {
		t.Skip("braucht Docker")
	}
	testcontainers.SkipIfProviderIsNotHealthy(t)
	ctx := context.Background()
	c, err := mssql.Run(ctx, "mcr.microsoft.com/mssql/server:2022-latest", mssql.WithAcceptEULA(), mssql.WithPassword("Admin-Test-2026!"))
	testcontainers.CleanupContainer(t, c)
	if err != nil {
		t.Fatal(err)
	}
	admin, _ := sql.Open("sqlserver", must(c.ConnectionString(ctx)))
	defer admin.Close()
	exec(t, admin,
		`CREATE DATABASE AX`,
		`USE AX; CREATE TABLE dbo.VENDTABLE (ACCOUNTNUM nvarchar(20), NAME nvarchar(60), COUNTRYREGIONID nvarchar(10), BLOCKED int, MODIFIEDDATETIME datetime2, NOTES nvarchar(200))`,
		`USE AX; INSERT INTO dbo.VENDTABLE VALUES (N'70012', N'  Folien AG  ', N'DEU', 0, '2026-11-30T08:15:00', N'intern'), (N'70013', N'Kartonwerk', N'AT', 1, NULL, NULL)`,
		`USE AX; EXEC('CREATE VIEW dbo.NORTO_SUPPLIERS AS SELECT ACCOUNTNUM, NAME, COUNTRYREGIONID, BLOCKED, MODIFIEDDATETIME FROM dbo.VENDTABLE')`,
		`CREATE LOGIN norto_read WITH PASSWORD = 'Read-Test-2026!', CHECK_POLICY = OFF`,
		`USE AX; CREATE USER norto_read FOR LOGIN norto_read; GRANT SELECT ON dbo.NORTO_SUPPLIERS TO norto_read`,
	)
	host, _ := c.Host(ctx)
	port, _ := c.MappedPort(ctx, "1433/tcp")
	src, err := Open(config.Env{Driver: "sqlserver", Host: host, Port: port.Port(), Database: "AX", User: "norto_read", Password: "Read-Test-2026!", TLS: "require"})
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()

	rows := collect(t, src, "SELECT * FROM dbo.NORTO_SUPPLIERS ORDER BY ACCOUNTNUM")
	if len(rows) != 2 || rows[0]["accountnum"] != "70012" || rows[0]["name"] != "  Folien AG  " || rows[1]["blocked"] != int64(1) {
		t.Fatalf("Zeilen falsch: %#v", rows)
	}
	if _, ok := rows[0]["modifieddatetime"].(time.Time); !ok || rows[1]["modifieddatetime"] != nil {
		t.Fatalf("Datum falsch: %#v", rows)
	}
	// Der Login sieht nur die View.
	if _, err := collectErr(src, "SELECT * FROM dbo.VENDTABLE"); err == nil {
		t.Fatal("Tabelle hinter der View lesbar")
	}
	if _, err := collectErr(src, "DELETE FROM dbo.NORTO_SUPPLIERS"); err == nil || !strings.Contains(err.Error(), "SELECT") {
		t.Fatalf("DELETE nicht abgelehnt: %v", err)
	}
}

func TestPostgres(t *testing.T) {
	if testing.Short() {
		t.Skip("braucht Docker")
	}
	testcontainers.SkipIfProviderIsNotHealthy(t)
	ctx := context.Background()
	c, err := postgres.Run(ctx, "postgres:17-alpine", postgres.WithDatabase("odoo"), postgres.WithUsername("admin"), postgres.WithPassword("admin"), postgres.BasicWaitStrategies())
	testcontainers.CleanupContainer(t, c)
	if err != nil {
		t.Fatal(err)
	}
	admin, _ := sql.Open("pgx", must(c.ConnectionString(ctx, "sslmode=disable")))
	defer admin.Close()
	exec(t, admin,
		`CREATE TABLE res_partner (ref text, name text, country text, write_date timestamp)`,
		`INSERT INTO res_partner VALUES ('70012', 'Folien AG', 'DE', '2026-11-30 08:15'), ('70013', 'Kartonwerk', 'AT', NULL)`,
		`CREATE VIEW norto_suppliers AS SELECT ref AS erp_number, name, country AS country_code, write_date FROM res_partner`,
		// Eine Funktion, die schreibt: kommt durch die Prüfung der Abfrage, muss an der lesenden Transaktion scheitern.
		`CREATE FUNCTION norto_writes() RETURNS int LANGUAGE sql AS $$ INSERT INTO res_partner(ref) VALUES ('x') RETURNING 1 $$`,
		`CREATE ROLE norto_read LOGIN PASSWORD 'read'`,
		`GRANT SELECT ON norto_suppliers TO norto_read`,
		`GRANT INSERT ON res_partner TO norto_read`, // absichtlich zu viel Recht, damit nur die Transaktion schützt
	)
	host, _ := c.Host(ctx)
	port, _ := c.MappedPort(ctx, "5432/tcp")
	src, err := Open(config.Env{Driver: "postgres", Host: host, Port: port.Port(), Database: "odoo", User: "norto_read", Password: "read", TLS: "off"})
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()

	rows := collect(t, src, "SELECT * FROM norto_suppliers ORDER BY erp_number")
	if len(rows) != 2 || rows[0]["erp_number"] != "70012" || rows[1]["country_code"] != "AT" {
		t.Fatalf("Zeilen falsch: %#v", rows)
	}
	if _, err := collectErr(src, "SELECT norto_writes()"); err == nil || !strings.Contains(err.Error(), "read-only") {
		t.Fatalf("Schreiben in lesender Transaktion möglich: %v", err)
	}
}

func collect(t *testing.T, s Source, q string) []Row {
	t.Helper()
	rows, err := collectErr(s, q)
	if err != nil {
		t.Fatal(err)
	}
	return rows
}

func collectErr(s Source, q string) ([]Row, error) {
	var out []Row
	for r, err := range s.Rows(context.Background(), config.Dataset{Name: "suppliers", Query: q}) {
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, nil
}

func exec(t *testing.T, db *sql.DB, stmts ...string) {
	t.Helper()
	for _, s := range stmts {
		if _, err := db.Exec(s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
}

func must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}
