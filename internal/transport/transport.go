// Package transport spricht mit Norto: koppeln, signieren (Ed25519), verschlüsseln (HPKE), senden, wiederholen.
package transport

import (
	"bytes"
	"context"
	"crypto/ecdh"
	"crypto/ed25519"
	"crypto/hpke"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/klauspost/compress/zstd"

	"github.com/Friedrich-X/norto-connector/internal/state"
)

var (
	ErrBlocked     = errors.New("der Connector ist in Norto gesperrt; neu koppeln mit neuem Code aus Norto")
	ErrTooOld      = errors.New("Norto verlangt eine neuere Version: docker compose pull && docker compose up -d")
	ErrAuth        = errors.New("Norto lehnt Signatur oder Uhrzeit ab (Uhr des Servers prüfen, sonst neu koppeln)")
	ErrNotEnrolled = errors.New("nicht gekoppelt: NORTO_ENROLL_CODE aus Norto → Einstellungen → Schnittstellen in die .env eintragen")
)

// Verfahren nach RFC 9180: DHKEM(X25519, HKDF-SHA256), HKDF-SHA256, ChaCha20-Poly1305.
var (
	KEM  = hpke.DHKEM(ecdh.X25519())
	KDF  = hpke.HKDFSHA256()
	AEAD = hpke.ChaCha20Poly1305()
)

// BatchInfo bindet den Geheimtext an Connector, Lieferung und Nummer; vertauschte Header lassen das Entschlüsseln scheitern.
func BatchInfo(connectorID, batchID string, seq int64) []byte {
	return fmt.Appendf(nil, "norto-batch-v1|%s|%s|%d", connectorID, batchID, seq)
}

// SigningString ist, was Ed25519 unterschreibt: Methode, Pfad, Zeitstempel, Nonce, SHA-256 des Inhalts, je eine Zeile.
func SigningString(method, path, ts, nonce string, body []byte) []byte {
	sum := sha256.Sum256(body)
	return []byte(method + "\n" + path + "\n" + ts + "\n" + nonce + "\n" + hex.EncodeToString(sum[:]))
}

type Status struct {
	LastRun   string `json:"last_run"`
	LastError string `json:"last_error"`
	Counts    any    `json:"counts"`
}

type HeartbeatReply struct {
	KeyID             string `json:"key_id"`
	NortoKey          string `json:"norto_key"`
	MinVersion        string `json:"min_version"`
	FullSyncRequested bool   `json:"full_sync_requested"`
}

type Client struct {
	Base, Version, Driver string
	HTTP                  *http.Client
	St                    *state.Store
	Log                   *slog.Logger
	Now                   func() time.Time
	Backoff               time.Duration // erste Pause, verdoppelt sich je Versuch
	Tries                 int

	last     Status
	keyStale bool
	zenc     *zstd.Encoder
}

func New(base, version, driver string, st *state.Store, log *slog.Logger) *Client {
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.TLSClientConfig = &tls.Config{MinVersion: tls.VersionTLS13}
	zenc, _ := zstd.NewWriter(nil)
	return &Client{Base: base, Version: version, Driver: driver, St: st, Log: log,
		HTTP: &http.Client{Transport: tr, Timeout: time.Minute}, Now: time.Now, Backoff: time.Second, Tries: 6, zenc: zenc}
}

func (c *Client) Enrolled() bool { return c.St.Get("connector_id") != "" }

// EnsureEnrolled koppelt beim ersten Start oder wenn ein neuer Code in der .env steht.
// Der private Schlüssel entsteht hier und verlässt den Container nie.
func (c *Client) EnsureEnrolled(ctx context.Context, code string) error {
	if code == "" {
		if !c.Enrolled() {
			return ErrNotEnrolled
		}
		return nil
	}
	sum := sha256.Sum256([]byte(code))
	codeHash := hex.EncodeToString(sum[:])
	if c.Enrolled() && c.St.Get("enroll_code_hash") == codeHash {
		return nil // mit diesem Code schon gekoppelt
	}
	pub, priv, err := ed25519.GenerateKey(nil)
	if err != nil {
		return err
	}
	body, _ := json.Marshal(map[string]string{"code": code, "public_key": base64.StdEncoding.EncodeToString(pub), "version": c.Version, "driver": c.Driver})
	status, b, err := c.do(ctx, "/v1/enroll", body, nil, false)
	if err != nil {
		return fmt.Errorf("koppeln: %w", err)
	}
	if status != http.StatusCreated {
		return fmt.Errorf("koppeln: Norto antwortet %d (Code abgelaufen oder schon benutzt? Neuen Code in Norto erzeugen)", status)
	}
	var r struct {
		ConnectorID string `json:"connector_id"`
		NortoKey    string `json:"norto_key"`
		KeyID       string `json:"key_id"`
	}
	if err := json.Unmarshal(b, &r); err != nil || r.ConnectorID == "" || r.KeyID == "" {
		return errors.New("koppeln: Antwort von Norto unvollständig")
	}
	if _, err := ParseNortoKey(r.NortoKey); err != nil {
		return fmt.Errorf("koppeln: %w", err)
	}
	// Neue Kopplung: neue Nummernfolge, nächster Lauf ist ein voller Abgleich.
	if err := c.St.Set("connector_id", r.ConnectorID, "private_key", base64.StdEncoding.EncodeToString(priv.Seed()),
		"norto_key", r.NortoKey, "key_id", r.KeyID, "enroll_code_hash", codeHash, "blocked", "", "sequence", "0", "last_full", ""); err != nil {
		return err
	}
	c.Log.Info("gekoppelt", "connector_id", r.ConnectorID)
	return nil
}

func ParseNortoKey(b64 string) (hpke.PublicKey, error) {
	raw, err := base64.StdEncoding.DecodeString(b64)
	if err != nil {
		return nil, errors.New("Norto-Schlüssel ist kein Base64")
	}
	pk, err := KEM.NewPublicKey(raw)
	if err != nil {
		return nil, fmt.Errorf("Norto-Schlüssel ungültig: %w", err)
	}
	return pk, nil
}

// Heartbeat meldet den Zustand und holt einen neuen Norto-Schlüssel, wenn sich key_id geändert hat.
func (c *Client) Heartbeat(ctx context.Context, s Status) (HeartbeatReply, error) {
	c.last = s
	var r HeartbeatReply
	body, _ := json.Marshal(struct {
		Version string `json:"version"`
		Driver  string `json:"driver"`
		Status
	}{c.Version, c.Driver, s})
	status, b, err := c.do(ctx, "/v1/heartbeat", body, nil, true)
	if err != nil {
		return r, err
	}
	if status != http.StatusOK {
		return r, fmt.Errorf("heartbeat: Norto antwortet %d", status)
	}
	if err := json.Unmarshal(b, &r); err != nil {
		return r, fmt.Errorf("heartbeat: %w", err)
	}
	if r.KeyID != "" && r.KeyID != c.St.Get("key_id") {
		if _, err := ParseNortoKey(r.NortoKey); err != nil {
			return r, fmt.Errorf("Schlüsselwechsel: %w", err)
		}
		if err := c.St.Set("norto_key", r.NortoKey, "key_id", r.KeyID); err != nil {
			return r, err
		}
		c.Log.Info("Norto-Schlüssel gewechselt", "key_id", r.KeyID)
	}
	c.keyStale = false
	return r, nil
}

// Send packt (zstd), verschlüsselt (HPKE) und sendet eine Lieferung. 409 heißt: schon angekommen, also Erfolg.
func (c *Client) Send(ctx context.Context, _ string, plain []byte) error {
	if c.keyStale {
		if _, err := c.Heartbeat(ctx, c.last); err != nil {
			return err
		}
	}
	id, keyID := c.St.Get("connector_id"), c.St.Get("key_id")
	pk, err := ParseNortoKey(c.St.Get("norto_key"))
	if err != nil {
		return err
	}
	seq, err := c.St.NextSeq()
	if err != nil {
		return err
	}
	batchID := randHex(16)
	ct, err := hpke.Seal(pk, KDF, AEAD, BatchInfo(id, batchID, seq), c.zenc.EncodeAll(plain, nil))
	if err != nil {
		return err
	}
	status, b, err := c.do(ctx, "/v1/batches", ct, map[string]string{"X-Batch-Id": batchID, "X-Sequence": strconv.FormatInt(seq, 10), "X-Key-Id": keyID}, true)
	if err != nil {
		return err
	}
	if status != http.StatusAccepted && status != http.StatusConflict {
		return fmt.Errorf("Lieferung: Norto antwortet %d", status)
	}
	var r struct {
		KeyID string `json:"key_id"`
	}
	if json.Unmarshal(b, &r) == nil && r.KeyID != "" && r.KeyID != keyID {
		c.keyStale = true // vor der nächsten Lieferung neuen Schlüssel holen
	}
	return nil
}

// Complete schließt einen vollen Abgleich ab; Norto setzt danach alles inaktiv, was darin fehlte.
func (c *Client) Complete(ctx context.Context, syncID, dataset string, total int) error {
	body, _ := json.Marshal(map[string]any{"dataset": dataset, "total": total})
	status, _, err := c.do(ctx, "/v1/syncs/"+syncID+"/complete", body, nil, true)
	if err != nil {
		return err
	}
	if status != http.StatusOK {
		return fmt.Errorf("Abschluss: Norto antwortet %d", status)
	}
	return nil
}

func (c *Client) do(ctx context.Context, path string, body []byte, hdr map[string]string, sign bool) (int, []byte, error) {
	for try := 0; ; try++ {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.Base+path, bytes.NewReader(body))
		if err != nil {
			return 0, nil, err
		}
		req.Header.Set("Content-Type", "application/json")
		if hdr != nil {
			req.Header.Set("Content-Type", "application/octet-stream")
		}
		req.Header.Set("User-Agent", "norto-connector/"+c.Version)
		req.Header.Set("X-Connector-Version", c.Version)
		for k, v := range hdr {
			req.Header.Set(k, v)
		}
		if sign {
			if err := c.sign(req, body); err != nil {
				return 0, nil, err
			}
		}
		var wait time.Duration
		resp, err := c.HTTP.Do(req)
		if err == nil {
			b, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
			resp.Body.Close()
			switch s := resp.StatusCode; {
			case s == http.StatusUnauthorized:
				return s, b, ErrAuth
			case s == http.StatusGone:
				c.St.Set("blocked", "1")
				return s, b, ErrBlocked
			case s == http.StatusUpgradeRequired:
				return s, b, ErrTooOld
			case s == http.StatusTooManyRequests:
				if sec, e := strconv.Atoi(resp.Header.Get("Retry-After")); e == nil {
					wait = time.Duration(sec) * time.Second
				}
				err = errors.New("Norto bittet um langsameres Senden (429)")
			case s >= 500:
				err = fmt.Errorf("Norto antwortet %d", s)
			default:
				return s, b, nil
			}
		}
		if try+1 >= c.Tries || ctx.Err() != nil {
			return 0, nil, err
		}
		if wait == 0 {
			wait = c.Backoff << try
		}
		c.Log.Warn("neuer Versuch", "pfad", path, "pause", wait.String(), "fehler", err.Error())
		select {
		case <-time.After(wait):
		case <-ctx.Done():
			return 0, nil, ctx.Err()
		}
	}
}

func (c *Client) sign(req *http.Request, body []byte) error {
	seed, err := base64.StdEncoding.DecodeString(c.St.Get("private_key"))
	if err != nil || len(seed) != ed25519.SeedSize {
		return ErrNotEnrolled
	}
	ts, nonce := strconv.FormatInt(c.Now().Unix(), 10), randHex(16)
	sig := ed25519.Sign(ed25519.NewKeyFromSeed(seed), SigningString(req.Method, req.URL.EscapedPath(), ts, nonce, body))
	req.Header.Set("X-Connector-Id", c.St.Get("connector_id"))
	req.Header.Set("X-Timestamp", ts)
	req.Header.Set("X-Nonce", nonce)
	req.Header.Set("X-Signature", base64.StdEncoding.EncodeToString(sig))
	return nil
}

func randHex(n int) string {
	b := make([]byte, n)
	rand.Read(b)
	return hex.EncodeToString(b)
}
