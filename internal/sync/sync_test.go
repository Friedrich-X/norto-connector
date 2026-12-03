package sync

import (
	"context"
	"errors"
	"io"
	"iter"
	"log/slog"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Friedrich-X/norto-connector/internal/config"
	"github.com/Friedrich-X/norto-connector/internal/fake"
	"github.com/Friedrich-X/norto-connector/internal/source"
	"github.com/Friedrich-X/norto-connector/internal/state"
	"github.com/Friedrich-X/norto-connector/internal/transport"
)

// Ende-zu-Ende: echter Stand, echter Client, Fake-Norto über HTTP. Nur die Quelle liegt im Speicher.

type memSource struct{ rows []source.Row }

func (m *memSource) Rows(context.Context, config.Dataset) iter.Seq2[source.Row, error] {
	return func(yield func(source.Row, error) bool) {
		for _, r := range m.rows {
			if !yield(r, nil) {
				return
			}
		}
	}
}
func (m *memSource) Close() error { return nil }

func sup(nr, name, country string) source.Row {
	return source.Row{"accountnum": nr, "name": " " + name + " ", "country_code": country}
}

type env struct {
	f   *fake.Server
	c   *transport.Client
	st  *state.Store
	src *memSource
	e   *Engine
}

func setup(t *testing.T, rows ...source.Row) *env {
	t.Helper()
	f := fake.New()
	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)
	st, err := state.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	c := transport.New(srv.URL, "1.0.0", "sqlserver", st, log)
	c.Backoff, c.Tries = time.Millisecond, 2
	if err := c.EnsureEnrolled(context.Background(), f.Code()); err != nil {
		t.Fatal(err)
	}
	src := &memSource{rows: rows}
	ds := config.Dataset{Name: "suppliers", Query: "SELECT * FROM v", Mapping: map[string]string{"erp_number": "ACCOUNTNUM"}}
	return &env{f, c, st, src, &Engine{Datasets: []config.Dataset{ds}, Src: src, St: st, Out: c, Log: log}}
}

func (v *env) run(t *testing.T, full bool) Counts {
	t.Helper()
	res, err := v.e.Run(context.Background(), full)
	if err != nil {
		t.Fatal(err)
	}
	return res["suppliers"]
}

func (v *env) rec(nr string) *fake.Record { return v.f.Get("suppliers", `{"erp_number":"`+nr+`"}`) }

func TestNewChangedDeleted(t *testing.T) {
	v := setup(t, sup("1", "Folien AG", "DEU"), sup("2", "Kartonwerk", "AT"), sup("3", "Leimfabrik", "CH"))
	if c := v.run(t, true); c.Upserts != 3 || len(v.f.Completed) != 1 {
		t.Fatalf("erster Lauf: %+v, completed %v", c, v.f.Completed)
	}
	if r := v.rec("1"); r == nil || r.Data["name"] != "Folien AG" || r.Data["country_code"] != "DE" || !r.Active {
		t.Fatalf("Zeile 1 falsch: %+v", r)
	}
	if c := v.run(t, false); c.Upserts != 0 || c.Deletes != 0 {
		t.Fatalf("ohne Änderung gesendet: %+v", c)
	}

	v.src.rows = []source.Row{sup("1", "Folien GmbH", "DE"), sup("2", "Kartonwerk", "AT"), sup("4", "Neu KG", "D")}
	c := v.run(t, false)
	if c.Upserts != 2 || c.Deletes != 1 {
		t.Fatalf("Delta falsch: %+v", c)
	}
	if v.rec("1").Data["name"] != "Folien GmbH" || v.rec("3").Active || !v.rec("4").Active || v.rec("4").Data["country_code"] != "DE" {
		t.Fatal("Änderung, Löschung oder Neuanlage nicht bei Norto")
	}
	if v.st.Count("suppliers") != 3 {
		t.Fatalf("Stand hat %d Zeilen", v.st.Count("suppliers"))
	}
}

func TestFullSyncInactivatesWhatIsMissingAtNorto(t *testing.T) {
	v := setup(t, sup("1", "A", "DE"), sup("2", "B", "DE"))
	v.run(t, true)
	// Lokaler Stand weg (z. B. Volume gelöscht): ohne Löschzeilen muss der volle Abgleich trotzdem stimmen.
	v.st.Apply("suppliers", []state.Change{{Key: `{"erp_number":"2"}`, Delete: true}})
	v.src.rows = v.src.rows[:1]
	v.run(t, true)
	if v.rec("2").Active || !v.rec("1").Active {
		t.Fatal("Zeile 2 nach vollem Abgleich noch aktiv")
	}
}

func TestInvalidRowsBlockComplete(t *testing.T) {
	v := setup(t, sup("1", "A", "DE"), sup("2", "B", "Atlantis"), source.Row{"accountnum": "3", "country_code": "DE"})
	c := v.run(t, true)
	if c.Invalid != 2 || c.Upserts != 1 || len(v.f.Completed) != 0 {
		t.Fatalf("%+v completed %v", c, v.f.Completed)
	}
	if c.Problems["country_code: ist kein ISO-Ländercode"] != 1 || c.Problems["Spalte name fehlt"] != 1 {
		t.Fatalf("Meldungen: %v", c.Problems)
	}
	for p := range c.Problems {
		if strings.Contains(p, "Atlantis") {
			t.Fatal("Wert aus der Zeile in der Meldung")
		}
	}
}

func TestEmptySourceDeletesNothing(t *testing.T) {
	v := setup(t, sup("1", "A", "DE"))
	v.run(t, false)
	v.src.rows = nil
	if c := v.run(t, false); c.Deletes != 0 || !v.rec("1").Active {
		t.Fatalf("leere Quelle hat gelöscht: %+v", c)
	}
}

func TestAbortMidSendResumes(t *testing.T) {
	v := setup(t)
	for _, nr := range []string{"1", "2", "3", "4", "5"} {
		v.src.rows = append(v.src.rows, sup(nr, "L"+nr, "DE"))
	}
	v.e.BlockSize = 2
	v.f.FailAfter = 1 // erster Block kommt an, dann ist Norto weg
	if _, err := v.e.Run(context.Background(), false); err == nil {
		t.Fatal("Abbruch nicht gemeldet")
	}
	if n := v.st.Count("suppliers"); n != 2 {
		t.Fatalf("Stand nach Abbruch: %d Zeilen, erwartet 2 (nur der quittierte Block)", n)
	}
	v.f.FailAfter = 0
	if c := v.run(t, false); c.Upserts != 3 {
		t.Fatalf("nach Abbruch %d statt 3 gesendet", c.Upserts)
	}
	for _, nr := range []string{"1", "2", "3", "4", "5"} {
		if r := v.rec(nr); r == nil || !r.Active {
			t.Fatalf("Zeile %s fehlt bei Norto", nr)
		}
	}
}

func TestBlocked(t *testing.T) {
	v := setup(t, sup("1", "A", "DE"))
	v.f.Block(v.st.Get("connector_id"))
	if _, err := v.e.Run(context.Background(), false); !errors.Is(err, transport.ErrBlocked) {
		t.Fatalf("erwartet gesperrt, bekam %v", err)
	}
	if v.st.Get("blocked") != "1" || v.st.Count("suppliers") != 0 {
		t.Fatal("Sperre nicht gemerkt oder Stand fortgeschrieben")
	}
}

func TestKeyRotation(t *testing.T) {
	v := setup(t, sup("1", "A", "DE"), sup("2", "B", "DE"))
	old := v.st.Get("key_id")
	v.f.RotateKey()
	v.e.BlockSize = 1
	v.run(t, false) // Block 1 mit altem Schlüssel (noch 7 Tage gültig), Block 2 nach Schlüsselwechsel
	if v.st.Get("key_id") == old || v.st.Get("key_id") != v.f.KeyID() {
		t.Fatal("neuer Norto-Schlüssel nicht übernommen")
	}
	if !v.rec("2").Active {
		t.Fatal("Lieferung mit neuem Schlüssel fehlt")
	}
}

func TestWrongTimestamp(t *testing.T) {
	v := setup(t, sup("1", "A", "DE"))
	v.c.Now = func() time.Time { return time.Now().Add(-6 * time.Minute) }
	if _, err := v.e.Run(context.Background(), false); !errors.Is(err, transport.ErrAuth) {
		t.Fatalf("erwartet 401, bekam %v", err)
	}
	if v.st.Count("suppliers") != 0 {
		t.Fatal("Stand trotz Ablehnung fortgeschrieben")
	}
}

func TestTooOld(t *testing.T) {
	v := setup(t, sup("1", "A", "DE"))
	v.f.MinVersion = "1.2.0"
	if _, err := v.e.Run(context.Background(), false); !errors.Is(err, transport.ErrTooOld) {
		t.Fatalf("erwartet 426, bekam %v", err)
	}
}

func TestPreviewSendsNothing(t *testing.T) {
	v := setup(t, sup("1", "A", "DE"))
	dir := filepath.Join(t.TempDir(), "preview")
	p := &Preview{Dir: dir}
	v.e.Out, v.e.Preview = p, true
	v.run(t, false)
	p.Close()
	b, err := os.ReadFile(filepath.Join(dir, "suppliers.ndjson"))
	if err != nil || !strings.Contains(string(b), `"name":"A"`) {
		t.Fatalf("Vorschau fehlt: %v %s", err, b)
	}
	if v.f.Accepted != 0 || v.st.Count("suppliers") != 0 {
		t.Fatal("Vorschau hat gesendet oder den Stand geändert")
	}
}

func TestNormalize(t *testing.T) {
	spec := config.Contract["sources"]
	key, data, err := Normalize(spec, nil, source.Row{"article_number": "A1", "erp_number": int64(70012), "site_code": "", "role": "PRIMARY", "active": int64(1), "supplier_article_number": nil})
	if err != nil {
		t.Fatal(err)
	}
	if len(key) != 2 || key["erp_number"] != "70012" || data["role"] != "primary" || data["active"] != true {
		t.Fatalf("key %v data %v", key, data)
	}
	if v, ok := data["supplier_article_number"]; !ok || v != nil {
		t.Fatal("leere vorhandene Spalte muss null sein, damit Norto den Wert leert")
	}
	key, _, err = Normalize(config.Contract["suppliers"], nil, source.Row{"erp_number": "1", "name": "X", "country_code": "XYZ", "blocked": "vielleicht"})
	if err == nil || key == nil || !strings.Contains(err.Error(), "blocked") {
		t.Fatalf("Fehler nicht erkannt oder Schlüssel verloren: %v %v", key, err)
	}
}

func TestNormalizeCompanyAndVolumes(t *testing.T) {
	key, data, err := Normalize(config.Contract["suppliers"], nil, source.Row{"company": "AT01", "erp_number": "100200", "name": "X",
		"country_code": "aut-de", "email": "info(at)x.de", "language": "DE_AT"})
	if err != nil || key["company"] != "AT01" || data["country_code"] != "AT" || data["email"] != nil || data["language"] != "de-at" {
		t.Fatalf("key %v data %v err %v", key, data, err)
	}
	key, data, err = Normalize(config.Contract["purchase_volumes"], nil, source.Row{"company": "AT01", "erp_number": "1", "article_number": "A",
		"plant_code": nil, "year": int64(2025), "currency": "eur", "unit": "kg", "quantity": []byte("160.0000000000000000"), "net_amount": "-10548.5000"})
	if err != nil || key["year"] != "2025" || key["currency"] != "EUR" || data["quantity"] != "160" || data["net_amount"] != "-10548.5" {
		t.Fatalf("key %v data %v err %v", key, data, err)
	}
	_, data, _ = Normalize(config.Contract["suppliers"], nil, source.Row{"erp_number": "1", "name": "X", "country_code": "DE", "email": "'A@X.de'; b@x.de"})
	if data["email"] != "a@x.de" {
		t.Fatalf("email %v", data["email"])
	}
	_, data, _ = Normalize(config.Contract["suppliers"], nil, source.Row{"erp_number": "1", "name": "X", "country_code": "DE", "iban": "at61 1904 3002 3457 3201", "bic": "kaputt"})
	if data["iban"] != "AT611904300234573201" || data["bic"] != nil {
		t.Fatalf("iban %v bic %v", data["iban"], data["bic"])
	}
	if _, ok := key["plant_code"]; ok {
		t.Fatal("leerer optionaler Schlüssel gehört nicht in den Schlüssel")
	}
	_, _, err = Normalize(config.Contract["purchase_volumes"], nil, source.Row{"erp_number": "1", "year": "2025", "currency": "EUR", "net_amount": "1.234,50"})
	if err == nil {
		t.Fatal("Zahl mit Komma muss abgelehnt werden")
	}
}

// Rohdaten: jede Zeile kommt unverändert an, auch was der Vertrag ablehnen würde; Änderung = neue Zeile, alte gelöscht.
func TestRawTableSendsEveryRowUnchanged(t *testing.T) {
	v := setup(t, source.Row{"gesellschaft": "RP01", "lieferantennummer": "301098", "sperrstatuscode": int64(2), "landcode": "Atlantis", "ort": nil},
		source.Row{"gesellschaft": "RP02", "lieferantennummer": "301098", "sperrstatuscode": int64(0), "landcode": "DEU", "ort": "Wien"})
	v.e.Datasets = []config.Dataset{{Name: "raw:NORTO_Lieferantenstamm", Query: "SELECT * FROM dbo.NORTO_Lieferantenstamm", Raw: true}}
	run := func(full bool) Counts {
		res, err := v.e.Run(context.Background(), full)
		if err != nil {
			t.Fatal(err)
		}
		return res["raw:NORTO_Lieferantenstamm"]
	}
	if c := run(true); c.Upserts != 2 || c.Invalid != 0 || len(v.f.Completed) != 1 {
		t.Fatalf("erster Lauf: %+v, completed %v", c, v.f.Completed)
	}
	key, data := Raw(v.src.rows[0])
	r := v.f.Get("raw:NORTO_Lieferantenstamm", `{"_row":"`+key["_row"].(string)+`"}`)
	if r == nil || r.Data["sperrstatuscode"] != "2" || r.Data["landcode"] != "Atlantis" || r.Data["ort"] != nil || data["ort"] != nil {
		t.Fatalf("Zeile nicht unverändert: %+v", r)
	}
	if c := run(false); c.Upserts != 0 || c.Deletes != 0 {
		t.Fatalf("ohne Änderung gesendet: %+v", c)
	}
	v.src.rows[0]["ort"] = "Graz"
	if c := run(false); c.Upserts != 1 || c.Deletes != 1 {
		t.Fatalf("Änderung nicht als neue Zeile: %+v", c)
	}
	if r.Active {
		t.Fatal("alte Fassung der Zeile noch aktiv")
	}
}
