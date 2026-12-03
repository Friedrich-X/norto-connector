package sync

import (
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"errors"
	"io"
	"iter"
	"log/slog"
	"net/http"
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

// End to end: real state, real client, fake Norto over HTTP. Only the source is in memory.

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
		t.Fatalf("first run: %+v, completed %v", c, v.f.Completed)
	}
	if r := v.rec("1"); r == nil || r.Data["name"] != "Folien AG" || r.Data["country_code"] != "DE" || !r.Active {
		t.Fatalf("row 1 wrong: %+v", r)
	}
	if c := v.run(t, false); c.Upserts != 0 || c.Deletes != 0 {
		t.Fatalf("sent without change: %+v", c)
	}

	v.src.rows = []source.Row{sup("1", "Folien GmbH", "DE"), sup("2", "Kartonwerk", "AT"), sup("4", "Neu KG", "D")}
	c := v.run(t, false)
	if c.Upserts != 2 || c.Deletes != 1 {
		t.Fatalf("delta wrong: %+v", c)
	}
	if v.rec("1").Data["name"] != "Folien GmbH" || v.rec("3").Active || !v.rec("4").Active || v.rec("4").Data["country_code"] != "DE" {
		t.Fatal("change, delete or insert missing at Norto")
	}
	if v.st.Count("suppliers") != 3 {
		t.Fatalf("state has %d rows", v.st.Count("suppliers"))
	}
}

func TestFullSyncInactivatesWhatIsMissingAtNorto(t *testing.T) {
	v := setup(t, sup("1", "A", "DE"), sup("2", "B", "DE"))
	v.run(t, true)
	// Local state gone (e.g. volume deleted): without delete lines the full sync must still be right.
	v.st.Apply("suppliers", []state.Change{{Key: `{"erp_number":"2"}`, Delete: true}})
	v.src.rows = v.src.rows[:1]
	v.run(t, true)
	if v.rec("2").Active || !v.rec("1").Active {
		t.Fatal("row 2 still active after full sync")
	}
}

func TestInvalidRowsBlockComplete(t *testing.T) {
	v := setup(t, sup("1", "A", "DE"), sup("2", "B", "Atlantis"), source.Row{"accountnum": "3", "country_code": "DE"})
	c := v.run(t, true)
	if c.Invalid != 2 || c.Upserts != 1 || len(v.f.Completed) != 0 {
		t.Fatalf("%+v completed %v", c, v.f.Completed)
	}
	if c.Problems["country_code: is not an ISO country code"] != 1 || c.Problems["column name missing"] != 1 {
		t.Fatalf("problems: %v", c.Problems)
	}
	for p := range c.Problems {
		if strings.Contains(p, "Atlantis") {
			t.Fatal("row value in the message")
		}
	}
}

func TestEmptySourceDeletesNothing(t *testing.T) {
	v := setup(t, sup("1", "A", "DE"))
	v.run(t, false)
	v.src.rows = nil
	if c := v.run(t, false); c.Deletes != 0 || !v.rec("1").Active {
		t.Fatalf("empty source deleted rows: %+v", c)
	}
}

func TestAbortMidSendResumes(t *testing.T) {
	v := setup(t)
	for _, nr := range []string{"1", "2", "3", "4", "5"} {
		v.src.rows = append(v.src.rows, sup(nr, "L"+nr, "DE"))
	}
	v.e.BlockSize = 2
	v.f.FailAfter = 1 // first batch arrives, then Norto is gone
	if _, err := v.e.Run(context.Background(), false); err == nil {
		t.Fatal("abort not reported")
	}
	if n := v.st.Count("suppliers"); n != 2 {
		t.Fatalf("state after abort: %d rows, want 2 (only the acknowledged batch)", n)
	}
	v.f.FailAfter = 0
	if c := v.run(t, false); c.Upserts != 3 {
		t.Fatalf("after abort sent %d instead of 3", c.Upserts)
	}
	for _, nr := range []string{"1", "2", "3", "4", "5"} {
		if r := v.rec(nr); r == nil || !r.Active {
			t.Fatalf("row %s missing at Norto", nr)
		}
	}
}

func TestBlocked(t *testing.T) {
	v := setup(t, sup("1", "A", "DE"))
	v.f.Block(v.st.Get("connector_id"))
	if _, err := v.e.Run(context.Background(), false); !errors.Is(err, transport.ErrBlocked) {
		t.Fatalf("want blocked, got %v", err)
	}
	if v.st.Get("blocked") != "1" || v.st.Count("suppliers") != 0 {
		t.Fatal("block not stored or state advanced")
	}
}

func TestKeyRotation(t *testing.T) {
	v := setup(t, sup("1", "A", "DE"), sup("2", "B", "DE"))
	old := v.st.Get("key_id")
	v.f.RotateKey()
	v.e.BlockSize = 1
	v.run(t, false) // batch 1 with the old key (valid 7 more days), batch 2 after the key change
	if v.st.Get("key_id") == old || v.st.Get("key_id") != v.f.KeyID() {
		t.Fatal("new Norto key not taken")
	}
	if !v.rec("2").Active {
		t.Fatal("batch with new key missing")
	}
}

func TestKeyChangeNeedsNortoSignature(t *testing.T) {
	v := setup(t, sup("1", "A", "DE"))
	if v.st.Get("signing_key") == "" {
		t.Fatal("signing key not pinned at enrollment")
	}
	old := v.st.Get("key_id")
	_, v.f.Signer, _ = ed25519.GenerateKey(nil) // someone in the TLS path hands out their own key
	v.f.RotateKey()
	if _, err := v.c.Heartbeat(context.Background(), transport.Status{}); !errors.Is(err, transport.ErrKeySig) {
		t.Fatalf("want ErrKeySig, got %v", err)
	}
	if v.st.Get("key_id") != old {
		t.Fatal("forged key taken")
	}
}

func TestReplayedOldKeySignatureIsRejected(t *testing.T) {
	v := setup(t, sup("1", "A", "DE"))
	old := v.st.Get("key_id")
	v.f.RotateKey()
	v.c.Now = func() time.Time { return time.Now().Add(25 * time.Hour) } // signature captured a day ago
	v.f.Now = v.c.Now
	v.f.KeyValidity = -time.Hour // what an attacker replays has long expired
	if _, err := v.c.Heartbeat(context.Background(), transport.Status{}); !errors.Is(err, transport.ErrKeySig) {
		t.Fatalf("want ErrKeySig, got %v", err)
	}
	if v.st.Get("key_id") != old {
		t.Fatal("expired key taken")
	}
}

func TestKeyChangeSignedBeforeCurrentKeyIsRejected(t *testing.T) {
	v := setup(t, sup("1", "A", "DE")) // current key signed valid for 24h
	old := v.st.Get("key_id")
	v.f.RotateKey()
	v.f.KeyValidity = time.Hour // still valid, but signed before the current one: a replayed old key
	if _, err := v.c.Heartbeat(context.Background(), transport.Status{}); !errors.Is(err, transport.ErrKeySig) {
		t.Fatalf("want ErrKeySig, got %v", err)
	}
	if v.st.Get("key_id") != old {
		t.Fatal("rolled back key taken")
	}
}

func TestBuiltinSigningKeyDecidesAtEnrollment(t *testing.T) {
	f := fake.New()
	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)
	enroll := func(pinned ed25519.PublicKey) error {
		st, err := state.Open(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { st.Close() })
		c := transport.New(srv.URL, "1.0.0", "sqlserver", st, slog.New(slog.NewTextHandler(io.Discard, nil)))
		c.Pinned = base64.StdEncoding.EncodeToString(pinned)
		return c.EnsureEnrolled(context.Background(), f.Code())
	}
	other, _, _ := ed25519.GenerateKey(nil) // a server that is not Norto signs with its own key
	if err := enroll(other); !errors.Is(err, transport.ErrKeySig) {
		t.Fatalf("want ErrKeySig, got %v", err)
	}
	if err := enroll(f.Signer.Public().(ed25519.PublicKey)); err != nil {
		t.Fatal(err)
	}
	transport.BuiltinSigningKey = "x"
	defer func() { transport.BuiltinSigningKey = "" }()
	if transport.New("http://norto.test", "", "", nil, nil).Pinned != "" || transport.New("https://connect.norto.ai", "", "", nil, nil).Pinned != "x" {
		t.Fatal("built-in key must apply to Norto and not to local test servers")
	}
}

func TestLegacyConnectorPinsSigningKeyOnHeartbeat(t *testing.T) {
	v := setup(t, sup("1", "A", "DE"))
	v.st.Set("signing_key", "") // enrolled before Norto signed its keys
	if _, err := v.c.Heartbeat(context.Background(), transport.Status{}); err != nil {
		t.Fatal(err)
	}
	if v.st.Get("signing_key") == "" {
		t.Fatal("signing key not pinned from heartbeat")
	}
}

func TestPing(t *testing.T) {
	v := setup(t)
	if err := v.c.Ping(context.Background()); err != nil {
		t.Fatal(err)
	}
	down := httptest.NewServer(http.NotFoundHandler())
	down.Close()
	v.c.Base = down.URL
	if v.c.Ping(context.Background()) == nil {
		t.Fatal("unreachable Norto not reported")
	}
}

func TestSequenceAndLock(t *testing.T) {
	dir := t.TempDir()
	st, _ := state.Open(dir)
	defer st.Close()
	for want := int64(1); want <= 3; want++ {
		if n, err := st.NextSeq(); err != nil || n != want {
			t.Fatalf("NextSeq %d %v, want %d", n, err, want)
		}
	}
	unlock, err := state.Lock(dir)
	if err != nil {
		t.Fatal(err)
	}
	got := make(chan bool)
	go func() {
		u, _ := state.Lock(dir) // a second "once" waits for the first
		got <- true
		u()
	}()
	select {
	case <-got:
		t.Fatal("second lock taken while the first is held")
	case <-time.After(100 * time.Millisecond):
	}
	unlock()
	<-got
	if fi, _ := os.Stat(filepath.Join(dir, "state.db-wal")); fi != nil && fi.Mode().Perm() != 0o600 {
		t.Fatalf("state.db-wal has mode %v", fi.Mode().Perm())
	}
}

func TestWrongTimestamp(t *testing.T) {
	v := setup(t, sup("1", "A", "DE"))
	v.c.Now = func() time.Time { return time.Now().Add(-6 * time.Minute) }
	if _, err := v.e.Run(context.Background(), false); !errors.Is(err, transport.ErrAuth) {
		t.Fatalf("want 401, got %v", err)
	}
	if v.st.Count("suppliers") != 0 {
		t.Fatal("state advanced despite rejection")
	}
}

func TestTooOld(t *testing.T) {
	v := setup(t, sup("1", "A", "DE"))
	v.f.MinVersion = "1.2.0"
	if _, err := v.e.Run(context.Background(), false); !errors.Is(err, transport.ErrTooOld) {
		t.Fatalf("want 426, got %v", err)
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
		t.Fatalf("preview missing: %v %s", err, b)
	}
	if v.f.Accepted != 0 || v.st.Count("suppliers") != 0 {
		t.Fatal("preview sent or changed the state")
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
		t.Fatal("empty existing column must be null so Norto clears the value")
	}
	key, _, err = Normalize(config.Contract["suppliers"], nil, source.Row{"erp_number": "1", "name": "X", "country_code": "XYZ", "blocked": "maybe"})
	if err == nil || key == nil || !strings.Contains(err.Error(), "blocked") {
		t.Fatalf("error not detected or key lost: %v %v", key, err)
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
	_, data, _ = Normalize(config.Contract["suppliers"], nil, source.Row{"erp_number": "1", "name": "X", "country_code": "DE", "iban": "at61 1904 3002 3457 3201", "bic": "broken"})
	if data["iban"] != "AT611904300234573201" || data["bic"] != nil {
		t.Fatalf("iban %v bic %v", data["iban"], data["bic"])
	}
	if _, ok := key["plant_code"]; ok {
		t.Fatal("empty optional key part must not be in the key")
	}
	_, _, err = Normalize(config.Contract["purchase_volumes"], nil, source.Row{"erp_number": "1", "year": "2025", "currency": "EUR", "net_amount": "1.234,50"})
	if err == nil {
		t.Fatal("number with decimal comma must be rejected")
	}
}

// Raw mode: every row arrives unchanged, even what the contract would reject; a change is a new row, the old one deleted.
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
		t.Fatalf("first run: %+v, completed %v", c, v.f.Completed)
	}
	key, data := Raw(v.src.rows[0])
	r := v.f.Get("raw:NORTO_Lieferantenstamm", `{"_row":"`+key["_row"].(string)+`"}`)
	if r == nil || r.Data["sperrstatuscode"] != "2" || r.Data["landcode"] != "Atlantis" || r.Data["ort"] != nil || data["ort"] != nil {
		t.Fatalf("row not unchanged: %+v", r)
	}
	if c := run(false); c.Upserts != 0 || c.Deletes != 0 {
		t.Fatalf("sent without change: %+v", c)
	}
	v.src.rows[0]["ort"] = "Graz"
	if c := run(false); c.Upserts != 1 || c.Deletes != 1 {
		t.Fatalf("change not sent as new row: %+v", c)
	}
	if r.Active {
		t.Fatal("old version of the row still active")
	}
}
