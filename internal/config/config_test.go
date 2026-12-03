package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestValidateQuery(t *testing.T) {
	ok := []string{
		"SELECT * FROM dbo.NORTO_SUPPLIERS",
		"select a, b from v where name = 'DELETE me; please';",
		"WITH x AS (SELECT 1 AS a) SELECT a FROM x",
		"SELECT [UPDATE], \"Delete\" FROM v -- drop table x",
		"SELECT DELETED, MODIFIEDDATETIME FROM v",
	}
	for _, q := range ok {
		if err := ValidateQuery(q); err != nil {
			t.Errorf("%q abgelehnt: %v", q, err)
		}
	}
	bad := []string{
		"DELETE FROM dbo.VENDTABLE",
		"SELECT * FROM v; DELETE FROM v",
		"SELECT * INTO kopie FROM v",
		"WITH d AS (DELETE FROM v RETURNING *) SELECT * FROM d",
		"EXEC xp_cmdshell 'dir'",
		"SELECT pg_read_file('/etc/passwd')",
		"SELECT * FROM OPENROWSET('x','y','z')",
		"UPDATE v SET a = 1",
		"",
	}
	for _, q := range bad {
		if err := ValidateQuery(q); err == nil {
			t.Errorf("%q angenommen", q)
		}
	}
}

func TestLoad(t *testing.T) {
	dir := t.TempDir()
	env := filepath.Join(dir, ".env")
	yml := filepath.Join(dir, "connector.yml")
	os.WriteFile(env, []byte("SOURCE_DRIVER=sqlserver   # Kommentar\nSOURCE_HOST=ax\nSOURCE_DATABASE=AX\nSOURCE_USER=norto_read\nSOURCE_PASSWORD=\"geheim # mit raute\"\nNORTO_URL=http://localhost:8080\n"), 0o600)
	os.WriteFile(yml, []byte("datasets:\n  materials:\n    query: SELECT * FROM M\n  suppliers:\n    query: SELECT * FROM S\nmapping:\n  suppliers:\n    erp_number: ACCOUNTNUM\n"), 0o600)
	for _, k := range []string{"SOURCE_DRIVER", "SOURCE_HOST", "SOURCE_DATABASE", "SOURCE_USER", "SOURCE_PASSWORD", "NORTO_URL"} {
		t.Setenv(k, "") // nach dem Test wieder wie vorher
		os.Unsetenv(k)
	}
	c, err := Load(env, yml)
	if err != nil {
		t.Fatal(err)
	}
	if c.Password != "geheim # mit raute" || c.Driver != "sqlserver" {
		t.Fatalf("env falsch gelesen: %q %q", c.Password, c.Driver)
	}
	if len(c.Datasets) != 2 || c.Datasets[0].Name != "suppliers" || c.Datasets[0].Mapping["erp_number"] != "ACCOUNTNUM" {
		t.Fatalf("Datensätze falsch: %+v", c.Datasets)
	}

	os.WriteFile(yml, []byte("datasets:\n  suppliers:\n    query: DELETE FROM S\n"), 0o600)
	if _, err := Load(env, yml); err == nil || !strings.Contains(err.Error(), "SELECT") {
		t.Fatalf("DELETE nicht abgelehnt: %v", err)
	}
	t.Setenv("NORTO_URL", "http://connect.norto.ai")
	if _, err := LoadEnv(); err == nil {
		t.Fatal("http nach außen angenommen")
	}
}

func TestLoadTables(t *testing.T) {
	dir := t.TempDir()
	yml := filepath.Join(dir, "connector.yml")
	os.WriteFile(yml, []byte("tables:\n  - dbo.NORTO_Lieferantenstamm\n  - NORTO_Materialien\n"), 0o600)
	ds, err := loadDatasets(yml)
	if err != nil || len(ds) != 2 || ds[0].Name != "raw:NORTO_Lieferantenstamm" || ds[0].Query != "SELECT * FROM dbo.NORTO_Lieferantenstamm" || !ds[0].Raw {
		t.Fatalf("%v %+v", err, ds)
	}
	for _, bad := range []string{"dbo.x; DROP TABLE y", "dbo.[x]", "a.b.c", "x--", "NORTO_Materialien\n  - NORTO_Materialien"} {
		os.WriteFile(yml, []byte("tables:\n  - "+bad+"\n"), 0o600)
		if _, err := loadDatasets(yml); err == nil {
			t.Fatalf("%q angenommen", bad)
		}
	}
}
