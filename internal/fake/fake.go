// Package fake is a Norto server for tests: enrolls, checks signature, time, nonce and sequence,
// decrypts, checks the content against the contract and stores it in memory, like the real server.
package fake

import (
	"bufio"
	"bytes"
	"cmp"
	"crypto/ed25519"
	"crypto/hpke"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/klauspost/compress/zstd"

	"github.com/Friedrich-X/norto-connector/internal/config"
	"github.com/Friedrich-X/norto-connector/internal/transport"
)

type Record struct {
	Data   map[string]any
	Active bool
}

type Server struct {
	mu  sync.Mutex
	mux *http.ServeMux

	Now               func() time.Time
	MinVersion        string
	FullSyncRequested bool
	FailAfter         int                // > 0: after this many accepted batches /batches answers 503
	Log               io.Writer          // not nil: log every request and every decrypted batch
	Signer            ed25519.PrivateKey // Norto's long-term key that signs every HPKE key
	KeyValidity       time.Duration      // how long a key signature is valid, default 24h

	Accepted   int
	Completed  []string // datasets with a completed full sync
	Heartbeats []map[string]any
	Data       map[string]map[string]*Record // dataset -> key (JSON) -> row

	codes map[string]time.Time
	keys  []nortoKey // keys[0] is the current one
	conns map[string]*conn
	syncs map[string]*fullSync
}

type nortoKey struct {
	id      string
	priv    hpke.PrivateKey
	retired time.Time
}

type conn struct {
	pub     ed25519.PublicKey
	blocked bool
	lastSeq int64
	nonces  map[string]time.Time
	batches map[string]bool
}

type fullSync struct {
	dataset string
	keys    map[string]bool
	lines   int
}

func New() *Server {
	s := &Server{Now: time.Now, Data: map[string]map[string]*Record{}, codes: map[string]time.Time{},
		conns: map[string]*conn{}, syncs: map[string]*fullSync{}, mux: http.NewServeMux()}
	_, s.Signer, _ = ed25519.GenerateKey(nil)
	s.RotateKey()
	s.mux.HandleFunc("POST /v1/enroll", s.enroll)
	s.mux.HandleFunc("POST /v1/heartbeat", s.signed(s.heartbeat))
	s.mux.HandleFunc("POST /v1/batches", s.signed(s.batches))
	s.mux.HandleFunc("POST /v1/syncs/{id}/complete", s.signed(s.complete))
	s.mux.HandleFunc("GET /fake/state", s.dump)
	s.mux.HandleFunc("POST /fake/code", func(w http.ResponseWriter, _ *http.Request) { fmt.Fprintln(w, s.Code()) })
	return s
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if s.Log == nil {
		s.mux.ServeHTTP(w, r)
		return
	}
	rec := &statusRecorder{ResponseWriter: w, status: 200}
	s.mux.ServeHTTP(rec, r)
	s.logf("%s  %s %s  %d bytes  -> %d %s", s.Now().Format("15:04:05"), r.Method, r.URL.Path, r.ContentLength, rec.status, http.StatusText(rec.status))
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(code int) { r.status = code; r.ResponseWriter.WriteHeader(code) }

func (s *Server) logf(format string, a ...any) {
	if s.Log != nil {
		fmt.Fprintf(s.Log, format+"\n", a...)
	}
}

// Code creates an enrollment code, valid for 15 minutes, usable once.
func (s *Server) Code() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	c := randHex(6)
	s.codes[c] = s.Now().Add(15 * time.Minute)
	return c
}

// AddCode adds a fixed enrollment code (for test setups), valid for 24 hours.
func (s *Server) AddCode(c string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.codes[c] = s.Now().Add(24 * time.Hour)
	return c
}

// RotateKey creates a new Norto key; the old one stays valid for 7 days.
func (s *Server) RotateKey() {
	priv, err := transport.KEM.GenerateKey()
	if err != nil {
		panic(err)
	}
	if len(s.keys) > 0 {
		s.keys[0].retired = s.Now()
	}
	s.keys = append([]nortoKey{{id: "k" + randHex(4), priv: priv}}, s.keys...)
}

func (s *Server) KeyID() string { s.mu.Lock(); defer s.mu.Unlock(); return s.keys[0].id }

func (s *Server) Block(id string) { s.mu.Lock(); defer s.mu.Unlock(); s.conns[id].blocked = true }

// Get returns a row, key like {"erp_number":"70012"}.
func (s *Server) Get(dataset, key string) *Record {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.Data[dataset][key]
}

func (s *Server) enroll(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Code      string `json:"code"`
		PublicKey string `json:"public_key"`
	}
	if json.NewDecoder(io.LimitReader(r.Body, 1<<16)).Decode(&req) != nil {
		http.Error(w, "bad json", 400)
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	exp, ok := s.codes[req.Code]
	if !ok || s.Now().After(exp) {
		http.Error(w, "code invalid", 403)
		return
	}
	delete(s.codes, req.Code)
	pub, err := base64.StdEncoding.DecodeString(req.PublicKey)
	if err != nil || len(pub) != ed25519.PublicKeySize {
		http.Error(w, "public_key invalid", 400)
		return
	}
	id := "con_" + randHex(8)
	s.conns[id] = &conn{pub: pub, nonces: map[string]time.Time{}, batches: map[string]bool{}}
	reply := s.signedKey()
	reply["connector_id"] = id
	writeJSON(w, 201, reply)
}

// signedKey is the current HPKE key with Norto's signature, as in enroll and heartbeat replies.
func (s *Server) signedKey() map[string]any {
	k := s.keys[0]
	pub := b64(k.priv.PublicKey().Bytes())
	until := s.Now().Add(cmp.Or(s.KeyValidity, 24*time.Hour)).Unix()
	return map[string]any{"key_id": k.id, "norto_key": pub, "signing_key": b64(s.Signer.Public().(ed25519.PublicKey)),
		"key_sig": b64(ed25519.Sign(s.Signer, transport.KeyMessage(k.id, pub, until))), "key_valid_until": until}
}

// signed checks sender, time, nonce, signature, block and version before the handler runs (under lock).
func (s *Server) signed(h func(http.ResponseWriter, *http.Request, string, *conn, []byte)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 16<<20))
		if err != nil {
			http.Error(w, "too large", 413)
			return
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		id := r.Header.Get("X-Connector-Id")
		c, ok := s.conns[id]
		if !ok {
			http.Error(w, "unknown connector", 401)
			return
		}
		now := s.Now()
		ts, err := strconv.ParseInt(r.Header.Get("X-Timestamp"), 10, 64)
		if err != nil || now.Sub(time.Unix(ts, 0)).Abs() > 5*time.Minute {
			http.Error(w, "timestamp", 401)
			return
		}
		nonce := r.Header.Get("X-Nonce")
		sig, _ := base64.StdEncoding.DecodeString(r.Header.Get("X-Signature"))
		msg := transport.SigningString(r.Method, r.URL.EscapedPath(), r.Header.Get("X-Timestamp"), nonce, body)
		if len(nonce) < 16 || !ed25519.Verify(c.pub, msg, sig) {
			http.Error(w, "signature", 401)
			return
		}
		if _, seen := c.nonces[nonce]; seen {
			http.Error(w, "nonce replay", 401)
			return
		}
		for n, t := range c.nonces {
			if now.Sub(t) > 10*time.Minute {
				delete(c.nonces, n)
			}
		}
		c.nonces[nonce] = now
		if c.blocked {
			http.Error(w, "blocked", 410)
			return
		}
		if s.MinVersion != "" && older(r.Header.Get("X-Connector-Version"), s.MinVersion) {
			http.Error(w, "upgrade", 426)
			return
		}
		h(w, r, id, c, body)
	}
}

func (s *Server) heartbeat(w http.ResponseWriter, _ *http.Request, _ string, _ *conn, body []byte) {
	var hb map[string]any
	json.Unmarshal(body, &hb)
	s.Heartbeats = append(s.Heartbeats, hb)
	s.logf("          heartbeat: %s", body)
	reply := s.signedKey()
	reply["min_version"], reply["full_sync_requested"] = s.MinVersion, s.FullSyncRequested
	writeJSON(w, 200, reply)
	s.FullSyncRequested = false
}

func (s *Server) batches(w http.ResponseWriter, r *http.Request, id string, c *conn, body []byte) {
	batchID, keyID := r.Header.Get("X-Batch-Id"), r.Header.Get("X-Key-Id")
	seq, err := strconv.ParseInt(r.Header.Get("X-Sequence"), 10, 64)
	if err != nil || batchID == "" {
		http.Error(w, "headers", 400)
		return
	}
	if c.batches[batchID] {
		writeJSON(w, 409, map[string]string{"key_id": s.keys[0].id})
		return
	}
	if seq <= c.lastSeq {
		http.Error(w, "sequence replay", 401)
		return
	}
	if s.FailAfter > 0 && s.Accepted >= s.FailAfter {
		http.Error(w, "unavailable", 503)
		return
	}
	var key hpke.PrivateKey
	for _, k := range s.keys {
		if k.id == keyID && (k.retired.IsZero() || s.Now().Sub(k.retired) < 7*24*time.Hour) {
			key = k.priv
		}
	}
	if key == nil {
		http.Error(w, "unknown key", 400)
		return
	}
	packed, err := hpke.Open(key, transport.KDF, transport.AEAD, transport.BatchInfo(id, batchID, seq), body)
	if err != nil {
		http.Error(w, "decrypt", 400)
		return
	}
	dec, _ := zstd.NewReader(nil, zstd.WithDecoderMaxMemory(64<<20))
	defer dec.Close()
	plain, err := dec.DecodeAll(packed, nil)
	if err != nil {
		http.Error(w, "zstd", 400)
		return
	}
	if err := s.apply(plain); err != nil {
		http.Error(w, err.Error(), 422)
		return
	}
	c.lastSeq, c.batches[batchID] = seq, true
	s.Accepted++
	s.logf("          batch %d: %d bytes encrypted, %d bytes compressed, decrypted:\n%s", seq, len(body), len(packed), indent(plain))
	writeJSON(w, 202, map[string]string{"key_id": s.keys[0].id})
}

// apply checks the whole batch against the contract before storing anything.
func (s *Server) apply(plain []byte) error {
	sc := bufio.NewScanner(bytes.NewReader(plain))
	sc.Buffer(nil, 1<<20)
	var hdr struct {
		Schema  int    `json:"schema"`
		Dataset string `json:"dataset"`
		Mode    string `json:"mode"`
		SyncID  string `json:"sync_id"`
		Part    int    `json:"part"`
	}
	if !sc.Scan() || json.Unmarshal(sc.Bytes(), &hdr) != nil {
		return fmt.Errorf("header missing")
	}
	spec, ok := config.Contract[hdr.Dataset]
	raw := strings.HasPrefix(hdr.Dataset, "raw:")
	if hdr.Schema != 1 || !(ok || raw) || (hdr.Mode != "delta" && hdr.Mode != "full") || hdr.SyncID == "" || hdr.Part < 1 {
		return fmt.Errorf("header invalid")
	}
	type op struct {
		Op   string         `json:"op"`
		Key  map[string]any `json:"key"`
		Data map[string]any `json:"data"`
	}
	var ops []op
	for sc.Scan() {
		var o op
		if err := json.Unmarshal(sc.Bytes(), &o); err != nil {
			return fmt.Errorf("line %d: %w", len(ops)+2, err)
		}
		check := checkOp
		if raw {
			check = checkRaw
		}
		if err := check(spec, o.Op, o.Key, o.Data); err != nil {
			return fmt.Errorf("line %d: %w", len(ops)+2, err)
		}
		ops = append(ops, o)
	}
	if len(ops) == 0 || len(ops) > 5000 {
		return fmt.Errorf("%d lines, allowed 1-5000", len(ops))
	}
	if hdr.Mode == "full" && s.syncs[hdr.SyncID] == nil {
		s.syncs[hdr.SyncID] = &fullSync{dataset: hdr.Dataset, keys: map[string]bool{}}
	}
	if s.Data[hdr.Dataset] == nil {
		s.Data[hdr.Dataset] = map[string]*Record{}
	}
	for _, o := range ops {
		kb, _ := json.Marshal(o.Key)
		k := string(kb)
		rec := s.Data[hdr.Dataset][k]
		if o.Op == "delete" {
			if rec != nil {
				rec.Active = false // what disappears from the ERP becomes inactive, not deleted
			}
			continue
		}
		if rec == nil {
			rec = &Record{Data: map[string]any{}}
			s.Data[hdr.Dataset][k] = rec
		}
		for f, v := range o.Data {
			rec.Data[f] = v
		}
		rec.Active = true
		if fs := s.syncs[hdr.SyncID]; fs != nil {
			fs.keys[k], fs.lines = true, fs.lines+1
		}
	}
	return nil
}

// checkRaw: raw rows have only their hash as key and any columns.
func checkRaw(_ config.Spec, op string, key, data map[string]any) error {
	if v, _ := key["_row"].(string); len(v) != 64 || len(key) != 1 {
		return fmt.Errorf("key _row missing")
	}
	switch op {
	case "delete":
		if data != nil {
			return fmt.Errorf("delete with data")
		}
	case "upsert":
		if len(data) == 0 {
			return fmt.Errorf("data missing")
		}
	default:
		return fmt.Errorf("unknown op %q", op)
	}
	return nil
}

func checkOp(spec config.Spec, op string, key, data map[string]any) error {
	for _, f := range spec.Key {
		if v, _ := key[f].(string); v == "" {
			return fmt.Errorf("key %s missing", f)
		}
	}
	for f := range key {
		if !spec.IsKey(f) {
			return fmt.Errorf("%s is not part of the key", f)
		}
	}
	switch op {
	case "delete":
		if data != nil {
			return fmt.Errorf("delete with data")
		}
	case "upsert":
		for _, f := range spec.Required {
			if data[f] == nil {
				return fmt.Errorf("required field %s missing", f)
			}
		}
		for f := range data {
			if spec.IsKey(f) || !slices.Contains(spec.Fields(), f) {
				return fmt.Errorf("field %s not in contract", f)
			}
		}
	default:
		return fmt.Errorf("unknown op %q", op)
	}
	return nil
}

func (s *Server) complete(w http.ResponseWriter, r *http.Request, _ string, _ *conn, body []byte) {
	var req struct {
		Dataset string `json:"dataset"`
		Total   int    `json:"total"`
	}
	json.Unmarshal(body, &req)
	fs := s.syncs[r.PathValue("id")]
	if fs == nil || fs.dataset != req.Dataset || fs.lines != req.Total {
		http.Error(w, "sync incomplete", 422) // parts missing: nothing is deactivated
		return
	}
	for k, rec := range s.Data[req.Dataset] {
		if !fs.keys[k] {
			rec.Active = false
		}
	}
	delete(s.syncs, r.PathValue("id"))
	s.Completed = append(s.Completed, req.Dataset)
	s.logf("          full sync %s completed, %d rows; whatever was missing is now inactive", req.Dataset, req.Total)
	writeJSON(w, 200, map[string]string{"key_id": s.keys[0].id})
}

func (s *Server) dump(w http.ResponseWriter, _ *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	writeJSON(w, 200, map[string]any{"data": s.Data, "accepted": s.Accepted, "completed": s.Completed, "connectors": len(s.conns)})
}

// older compares versions like 1.2.3; anything that is not a number (dev) counts as 0.
func older(v, min string) bool {
	a, b := strings.Split(strings.TrimPrefix(v, "v"), "."), strings.Split(strings.TrimPrefix(min, "v"), ".")
	for i := range max(len(a), len(b)) {
		var x, y int
		if i < len(a) {
			x, _ = strconv.Atoi(a[i])
		}
		if i < len(b) {
			y, _ = strconv.Atoi(b[i])
		}
		if x != y {
			return x < y
		}
	}
	return false
}

func indent(b []byte) string {
	return "            " + strings.ReplaceAll(strings.TrimSpace(string(b)), "\n", "\n            ")
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}

func b64(b []byte) string { return base64.StdEncoding.EncodeToString(b) }

func randHex(n int) string {
	b := make([]byte, n)
	rand.Read(b)
	return hex.EncodeToString(b)
}
