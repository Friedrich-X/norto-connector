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
		"SELECT REPLACE(NAME, '  ', ' ') AS name FROM v",
	}
	for _, q := range ok {
		if err := ValidateQuery(q); err != nil {
			t.Errorf("%q rejected: %v", q, err)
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
		"SELECT 1 TRUNCATE TABLE v", // T-SQL needs no semicolon between statements
		"",
	}
	for _, q := range bad {
		if err := ValidateQuery(q); err == nil {
			t.Errorf("%q accepted", q)
		}
	}
}

func TestLoad(t *testing.T) {
	dir := t.TempDir()
	env := filepath.Join(dir, ".env")
	yml := filepath.Join(dir, "connector.yml")
	os.WriteFile(env, []byte("SOURCE_DRIVER=sqlserver   # comment\nSOURCE_HOST=ax\nSOURCE_DATABASE=AX\nSOURCE_USER=norto_read\nSOURCE_PASSWORD=\"secret # with hash\"\nNORTO_URL=http://localhost:8080\n"), 0o600)
	os.WriteFile(yml, []byte("datasets:\n  materials:\n    query: SELECT * FROM M\n  suppliers:\n    query: SELECT * FROM S\nmapping:\n  suppliers:\n    erp_number: ACCOUNTNUM\n"), 0o600)
	for _, k := range []string{"SOURCE_DRIVER", "SOURCE_HOST", "SOURCE_DATABASE", "SOURCE_USER", "SOURCE_PASSWORD", "NORTO_URL"} {
		t.Setenv(k, "") // restored after the test
		os.Unsetenv(k)
	}
	c, err := Load(env, yml)
	if err != nil {
		t.Fatal(err)
	}
	if c.Password != "secret # with hash" || c.Driver != "sqlserver" {
		t.Fatalf("env read wrong: %q %q", c.Password, c.Driver)
	}
	if len(c.Datasets) != 2 || c.Datasets[0].Name != "suppliers" || c.Datasets[0].Mapping["erp_number"] != "ACCOUNTNUM" {
		t.Fatalf("datasets wrong: %+v", c.Datasets)
	}

	os.WriteFile(yml, []byte("datasets:\n  suppliers:\n    query: DELETE FROM S\n"), 0o600)
	if _, err := Load(env, yml); err == nil || !strings.Contains(err.Error(), "SELECT") {
		t.Fatalf("DELETE not rejected: %v", err)
	}
	// Docker Compose reads "NORTO_ENROLL_CODE=   # note" as the note; it must not count as a code.
	t.Setenv("NORTO_ENROLL_CODE", "# once, from Norto; leave empty afterwards")
	if e, err := LoadEnv(); err != nil || e.EnrollCode != "" {
		t.Fatalf("comment taken as enrollment code: %q %v", e.EnrollCode, err)
	}
	t.Setenv("NORTO_URL", "http://connect.norto.ai")
	if _, err := LoadEnv(); err == nil {
		t.Fatal("http to the outside accepted")
	}
}

// The templates the customer downloads must work as they are and use raw mode (only view names).
func TestDeployTemplates(t *testing.T) {
	for _, f := range []string{"connector.dynamics-ax.yml", "connector.odoo.yml"} {
		ds, err := loadDatasets(filepath.Join("..", "..", "deploy", f))
		if err != nil || len(ds) == 0 {
			t.Fatalf("%s: %v", f, err)
		}
		for _, d := range ds {
			if !d.Raw {
				t.Fatalf("%s: %s is not raw mode", f, d.Name)
			}
		}
	}
}

func TestLoadTables(t *testing.T) {
	dir := t.TempDir()
	yml := filepath.Join(dir, "connector.yml")
	os.WriteFile(yml, []byte("tables:\n  - dbo.NORTO_SUPPLIERS\n  - NORTO_MATERIALS\n"), 0o600)
	ds, err := loadDatasets(yml)
	if err != nil || len(ds) != 2 || ds[0].Name != "raw:NORTO_SUPPLIERS" || ds[0].Query != "SELECT * FROM dbo.NORTO_SUPPLIERS" || !ds[0].Raw {
		t.Fatalf("%v %+v", err, ds)
	}
	for _, bad := range []string{"dbo.x; DROP TABLE y", "dbo.[x]", "a.b.c", "x--", "NORTO_MATERIALS\n  - NORTO_MATERIALS"} {
		os.WriteFile(yml, []byte("tables:\n  - "+bad+"\n"), 0o600)
		if _, err := loadDatasets(yml); err == nil {
			t.Fatalf("%q accepted", bad)
		}
	}
}
