// Package transport talks to Norto: enroll, sign (Ed25519), encrypt (HPKE), send, retry.
package transport

import (
	"bytes"
	"cmp"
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
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/klauspost/compress/zstd"

	"github.com/Friedrich-X/norto-connector/internal/state"
)

var (
	ErrBlocked     = errors.New("connector is blocked in Norto; enroll again with a new code from Norto")
	ErrTooOld      = errors.New("Norto requires a newer version: docker compose pull && docker compose up -d")
	ErrAuth        = errors.New("Norto rejected the request (check the server clock, otherwise enroll again)")
	ErrNotEnrolled = errors.New("not enrolled: put NORTO_ENROLL_CODE from Norto (Settings, Integrations) into .env")
	ErrKeySig      = errors.New("new Norto key is not signed by Norto; key not accepted")
)

// BuiltinSigningKey is Norto's public signing key (base64), set at release build time with
// -ldflags "-X github.com/Friedrich-X/norto-connector/internal/transport.BuiltinSigningKey=...".
var BuiltinSigningKey string

// LocalHost says whether a host is a local test address (fake server, .local, .test).
func LocalHost(h string) bool {
	return h == "localhost" || h == "127.0.0.1" || h == "::1" || strings.HasSuffix(h, ".local") || strings.HasSuffix(h, ".test")
}

// RFC 9180: DHKEM(X25519, HKDF-SHA256), HKDF-SHA256, ChaCha20-Poly1305.
var (
	KEM  = hpke.DHKEM(ecdh.X25519())
	KDF  = hpke.HKDFSHA256()
	AEAD = hpke.ChaCha20Poly1305()
)

// BatchInfo binds the ciphertext to connector, batch and sequence; swapped headers make decryption fail.
func BatchInfo(connectorID, batchID string, seq int64) []byte {
	return fmt.Appendf(nil, "norto-batch-v1|%s|%s|%d", connectorID, batchID, seq)
}

// SigningString is what the connector signs: method, path, timestamp, nonce, SHA-256 of the body, one per line.
func SigningString(method, path, ts, nonce string, body []byte) []byte {
	sum := sha256.Sum256(body)
	return []byte(method + "\n" + path + "\n" + ts + "\n" + nonce + "\n" + hex.EncodeToString(sum[:]))
}

// KeyMessage is what Norto signs with its long-term signing key for every HPKE key it hands out. validUntil
// (Unix seconds) keeps a captured old signature from being replayed after a key change.
func KeyMessage(keyID, nortoKey string, validUntil int64) []byte {
	return fmt.Appendf(nil, "norto-key-v1|%s|%s|%d", keyID, nortoKey, validUntil)
}

type Status struct {
	LastRun   string `json:"last_run"`
	LastError string `json:"last_error"`
	Counts    any    `json:"counts"`
}

// NortoKey is the HPKE key in enroll and heartbeat replies, signed by Norto's long-term signing key.
type NortoKey struct {
	KeyID      string `json:"key_id"`
	NortoKey   string `json:"norto_key"`
	SigningKey string `json:"signing_key"`
	KeySig     string `json:"key_sig"`
	ValidUntil int64  `json:"key_valid_until"`
}

type HeartbeatReply struct {
	NortoKey
	MinVersion        string `json:"min_version"`
	FullSyncRequested bool   `json:"full_sync_requested"`
}

type Client struct {
	Base, Version, Driver string
	HTTP                  *http.Client
	St                    *state.Store
	Log                   *slog.Logger
	Now                   func() time.Time
	Backoff               time.Duration // first pause, doubles per try
	Tries                 int
	Pinned                string // Norto's signing key from the build; empty for local test servers

	last     Status
	keyStale bool
	zenc     *zstd.Encoder
}

func New(base, version, driver string, st *state.Store, log *slog.Logger) *Client {
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.TLSClientConfig = &tls.Config{MinVersion: tls.VersionTLS13}
	zenc, _ := zstd.NewWriter(nil)
	pinned := BuiltinSigningKey
	if u, err := url.Parse(base); err == nil && LocalHost(u.Hostname()) {
		pinned = ""
	}
	return &Client{Base: base, Pinned: pinned, Version: version, Driver: driver, St: st, Log: log,
		HTTP: &http.Client{Transport: tr, Timeout: time.Minute}, Now: time.Now, Backoff: time.Second, Tries: 6, zenc: zenc}
}

func (c *Client) Enrolled() bool { return c.St.Get("connector_id") != "" }

// EnsureEnrolled enrolls on first start or when a new code is in .env. The private key never leaves the container.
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
		return nil
	}
	pub, priv, err := ed25519.GenerateKey(nil)
	if err != nil {
		return err
	}
	body, _ := json.Marshal(map[string]string{"code": code, "public_key": base64.StdEncoding.EncodeToString(pub), "version": c.Version, "driver": c.Driver})
	status, b, err := c.do(ctx, "/v1/enroll", body, nil, false)
	if err != nil {
		return fmt.Errorf("enroll: %w", err)
	}
	if status != http.StatusCreated {
		return fmt.Errorf("enroll: Norto answered %d %s (code expired or already used? Create a new code in Norto)", status, reason(b))
	}
	var r struct {
		NortoKey
		ConnectorID string `json:"connector_id"`
	}
	if err := json.Unmarshal(b, &r); err != nil || r.ConnectorID == "" || r.KeyID == "" {
		return errors.New("enroll: incomplete reply from Norto")
	}
	if _, err := ParseNortoKey(r.NortoKey.NortoKey); err != nil {
		return fmt.Errorf("enroll: %w", err)
	}
	// Release builds carry Norto's signing key; otherwise it is pinned here. Every later key change must be signed with it.
	if c.Pinned != "" {
		r.SigningKey = c.Pinned
		if err := c.verifyKey(c.Pinned, r.NortoKey); err != nil {
			return fmt.Errorf("enroll: %w", err)
		}
	} else if r.SigningKey != "" && c.verifyKey(r.SigningKey, r.NortoKey) != nil {
		return fmt.Errorf("enroll: %w", ErrKeySig)
	}
	// New enrollment: new sequence, next run is a full sync.
	if err := c.St.Set("connector_id", r.ConnectorID, "private_key", base64.StdEncoding.EncodeToString(priv.Seed()),
		"norto_key", r.NortoKey.NortoKey, "key_id", r.KeyID, "signing_key", r.SigningKey, "key_valid_until", strconv.FormatInt(r.ValidUntil, 10), "enroll_code_hash", codeHash,
		"blocked", "", "sequence", "0", "last_full", ""); err != nil {
		return err
	}
	c.Log.Info("enrolled", "connector_id", r.ConnectorID)
	return nil
}

func ParseNortoKey(b64 string) (hpke.PublicKey, error) {
	raw, err := base64.StdEncoding.DecodeString(b64)
	if err != nil {
		return nil, errors.New("Norto key is not base64")
	}
	pk, err := KEM.NewPublicKey(raw)
	if err != nil {
		return nil, fmt.Errorf("Norto key invalid: %w", err)
	}
	return pk, nil
}

func (c *Client) verifyKey(signingKey string, k NortoKey) error {
	pub, err1 := base64.StdEncoding.DecodeString(signingKey)
	sig, err2 := base64.StdEncoding.DecodeString(k.KeySig)
	if err1 != nil || err2 != nil || len(pub) != ed25519.PublicKeySize || !ed25519.Verify(pub, KeyMessage(k.KeyID, k.NortoKey, k.ValidUntil), sig) {
		return ErrKeySig
	}
	if c.Now().Unix() > k.ValidUntil {
		return fmt.Errorf("%w (signature expired)", ErrKeySig)
	}
	return nil
}

// Ping checks that Norto is reachable (network, firewall, TLS 1.3) without sending anything.
func (c *Client) Ping(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.Base+"/", nil)
	if err != nil {
		return err
	}
	req.Header.Set("User-Agent", "norto-connector/"+c.Version)
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return err
	}
	resp.Body.Close()
	if resp.StatusCode >= 500 {
		return fmt.Errorf("Norto answered %d", resp.StatusCode)
	}
	return nil
}

// Heartbeat reports the state and takes a new Norto key when key_id changed.
func (c *Client) Heartbeat(ctx context.Context, s Status) (HeartbeatReply, error) {
	c.last = s
	if r := []rune(s.LastError); len(r) > 1000 { // Norto accepts at most 2000 characters
		s.LastError = string(r[:1000]) + "..."
	}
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
		return r, fmt.Errorf("heartbeat: Norto answered %d %s", status, reason(b))
	}
	if err := json.Unmarshal(b, &r); err != nil {
		return r, fmt.Errorf("heartbeat: %w", err)
	}
	if err := c.takeKey(r.NortoKey); err != nil {
		return r, err
	}
	c.keyStale = false
	return r, nil
}

// takeKey stores a new Norto key. With a pinned signing key it must carry Norto's signature. Connectors enrolled
// before signatures existed pin the signing key from the first heartbeat that has one.
func (c *Client) takeKey(k NortoKey) error {
	pinned := cmp.Or(c.Pinned, c.St.Get("signing_key"))
	if pinned == "" && k.SigningKey != "" {
		if err := c.verifyKey(k.SigningKey, k); err != nil {
			return err
		}
		if err := c.St.Set("signing_key", k.SigningKey, "key_valid_until", strconv.FormatInt(k.ValidUntil, 10)); err != nil {
			return err
		}
		pinned = k.SigningKey
	}
	if k.KeyID == "" || k.KeyID == c.St.Get("key_id") {
		return nil
	}
	if pinned != "" {
		if err := c.verifyKey(pinned, k); err != nil {
			return err
		}
		// A key change must be signed later than the key it replaces, so an old signature cannot roll it back.
		if last, _ := strconv.ParseInt(c.St.Get("key_valid_until"), 10, 64); k.ValidUntil < last {
			return fmt.Errorf("%w (older than the current key)", ErrKeySig)
		}
	}
	if _, err := ParseNortoKey(k.NortoKey); err != nil {
		return fmt.Errorf("key change: %w", err)
	}
	if err := c.St.Set("norto_key", k.NortoKey, "key_id", k.KeyID, "key_valid_until", strconv.FormatInt(k.ValidUntil, 10)); err != nil {
		return err
	}
	c.Log.Info("Norto key changed", "key_id", k.KeyID)
	return nil
}

// Send compresses (zstd), encrypts (HPKE) and sends one batch. 409 means already received, so it counts as success.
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
		return fmt.Errorf("batch: Norto answered %d %s", status, reason(b))
	}
	var r struct {
		KeyID string `json:"key_id"`
	}
	if json.Unmarshal(b, &r) == nil && r.KeyID != "" && r.KeyID != keyID {
		c.keyStale = true // fetch the new key before the next batch
	}
	return nil
}

// Complete finishes a full sync; Norto then deactivates whatever was missing from it.
func (c *Client) Complete(ctx context.Context, syncID, dataset string, total int) error {
	body, _ := json.Marshal(map[string]any{"dataset": dataset, "total": total})
	status, b, err := c.do(ctx, "/v1/syncs/"+syncID+"/complete", body, nil, true)
	if err != nil {
		return err
	}
	if status != http.StatusOK {
		return fmt.Errorf("complete: Norto answered %d %s", status, reason(b))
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
				return s, b, fmt.Errorf("%w: %s", ErrAuth, reason(b))
			case s == http.StatusGone:
				c.St.Set("blocked", "1")
				return s, b, ErrBlocked
			case s == http.StatusUpgradeRequired:
				return s, b, ErrTooOld
			case s == http.StatusTooManyRequests:
				if sec, e := strconv.Atoi(resp.Header.Get("Retry-After")); e == nil {
					wait = time.Duration(sec) * time.Second
				}
				err = errors.New("Norto asks to slow down (429)")
			case s >= 500:
				err = fmt.Errorf("Norto answered %d", s)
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
		c.Log.Warn("retrying", "path", path, "pause", wait.String(), "error", err.Error())
		select {
		case <-time.After(wait):
		case <-ctx.Done():
			return 0, nil, ctx.Err()
		}
	}
}

// reason pulls Norto's short error text out of a reply ({"error": "..."} or plain text).
func reason(b []byte) string {
	var r struct {
		Error string `json:"error"`
	}
	s := strings.TrimSpace(string(b))
	if json.Unmarshal(b, &r) == nil {
		s = r.Error
	}
	if len(s) > 200 {
		s = s[:200]
	}
	return s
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
