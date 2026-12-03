// Package sync normalisiert Zeilen, vergleicht sie mit dem lokalen Stand und schickt die Änderungen blockweise.
package sync

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"

	"github.com/Friedrich-X/norto-connector/internal/config"
	"github.com/Friedrich-X/norto-connector/internal/source"
	"github.com/Friedrich-X/norto-connector/internal/state"
)

// Sender ist Norto (transport.Client) oder die Vorschau.
type Sender interface {
	Send(ctx context.Context, dataset string, body []byte) error
	Complete(ctx context.Context, syncID, dataset string, total int) error
}

type Counts struct {
	Rows     int            `json:"rows"`
	Upserts  int            `json:"upserts"`
	Deletes  int            `json:"deletes"`
	Invalid  int            `json:"invalid"`
	Problems map[string]int `json:"problems,omitempty"` // Meldung -> Anzahl, ohne Werte aus den Zeilen
}

type Engine struct {
	Datasets  []config.Dataset
	Src       source.Source
	St        *state.Store
	Out       Sender
	Preview   bool // Stand nicht fortschreiben
	BlockSize int  // höchstens so viele Zeilen je Lieferung, Standard 5000
	Log       *slog.Logger
}

// Run gleicht alle Datensätze ab. full schickt alle Zeilen und schließt mit complete ab.
func (e *Engine) Run(ctx context.Context, full bool) (map[string]Counts, error) {
	out := map[string]Counts{}
	for _, ds := range e.Datasets {
		c, err := e.dataset(ctx, ds, full)
		out[ds.Name] = c
		if err != nil {
			return out, fmt.Errorf("%s: %w", ds.Name, err)
		}
	}
	return out, nil
}

func (e *Engine) dataset(ctx context.Context, ds config.Dataset, full bool) (Counts, error) {
	c := Counts{Problems: map[string]int{}}
	spec := config.Contract[ds.Name]
	mode, syncID, part := "delta", randHex(16), 0
	if full {
		mode = "full"
	}
	size := e.BlockSize
	if size <= 0 || size > 5000 {
		size = 5000
	}
	var lines [][]byte
	var changes []state.Change
	flush := func() error {
		if len(lines) == 0 {
			return nil
		}
		part++
		hdr, _ := json.Marshal(map[string]any{"schema": 1, "dataset": ds.Name, "mode": mode, "sync_id": syncID, "part": part})
		body := append(bytes.Join(append([][]byte{hdr}, lines...), []byte("\n")), '\n')
		if err := e.Out.Send(ctx, ds.Name, body); err != nil {
			return err
		}
		if !e.Preview { // erst nach der Quittung fortschreiben, sonst geht beim nächsten Lauf nichts verloren
			if err := e.St.Apply(ds.Name, changes); err != nil {
				return err
			}
		}
		lines, changes = lines[:0], changes[:0]
		return nil
	}
	add := func(line []byte, ch state.Change) error {
		lines, changes = append(lines, line), append(changes, ch)
		if len(lines) >= size {
			return flush()
		}
		return nil
	}

	if err := e.St.ResetSeen(); err != nil {
		return c, err
	}
	for row, err := range e.Src.Rows(ctx, ds) {
		if err != nil {
			return c, err
		}
		c.Rows++
		var key, data map[string]any
		var nerr error
		if ds.Raw {
			key, data = Raw(row)
		} else {
			key, data, nerr = Normalize(spec, ds.Mapping, row)
		}
		var old string
		var known bool
		if key != nil { // auch ungültige Zeilen mit gültigem Schlüssel gelten als gesehen, damit sie nicht gelöscht werden
			kj, _ := json.Marshal(key)
			if old, known, err = e.St.See(ds.Name, string(kj)); err != nil {
				return c, err
			}
		}
		if nerr != nil {
			c.Invalid++
			c.Problems[nerr.Error()]++
			continue
		}
		kj, _ := json.Marshal(key)
		hj, _ := json.Marshal([]any{key, data})
		sum := sha256.Sum256(hj)
		h := hex.EncodeToString(sum[:])
		if full || !known || old != h {
			line, _ := json.Marshal(map[string]any{"op": "upsert", "key": key, "data": data})
			c.Upserts++
			if err := add(line, state.Change{Key: string(kj), Hash: h}); err != nil {
				return c, err
			}
		}
	}
	if c.Rows == 0 && e.St.Count(ds.Name) > 0 {
		// Eine leere View ist fast immer ein Fehler in der Quelle, kein ERP ohne Lieferanten.
		e.Log.Warn("Quelle liefert keine Zeilen, der lokale Stand schon; nichts wird gelöscht", "dataset", ds.Name)
		return c, nil
	}
	gone, err := e.St.Unseen(ds.Name)
	if err != nil {
		return c, err
	}
	for _, k := range gone {
		c.Deletes++
		if err := add([]byte(`{"op":"delete","key":`+k+`}`), state.Change{Key: k, Delete: true}); err != nil {
			return c, err
		}
	}
	if err := flush(); err != nil {
		return c, err
	}
	if full {
		if c.Invalid > 0 {
			// Sonst setzt Norto Zeilen inaktiv, die nur wegen eines Fehlers in der Quelle fehlen.
			e.Log.Warn("voller Abgleich ohne Abschluss, weil Zeilen ungültig sind; Norto setzt nichts inaktiv", "dataset", ds.Name, "invalid", c.Invalid)
		} else if c.Upserts > 0 {
			if err := e.Out.Complete(ctx, syncID, ds.Name, c.Upserts); err != nil {
				return c, err
			}
		}
	}
	return c, nil
}

// Preview schreibt, was gesendet würde, nach Dir/<datensatz>.ndjson (Dir "-": stdout) und sendet nichts.
type Preview struct {
	Dir   string
	files map[string]*os.File
}

func (p *Preview) Send(_ context.Context, dataset string, body []byte) error {
	if p.Dir == "-" {
		_, err := os.Stdout.Write(body)
		return err
	}
	if p.files == nil {
		p.files = map[string]*os.File{}
	}
	f := p.files[dataset]
	if f == nil {
		if err := os.MkdirAll(p.Dir, 0o700); err != nil {
			return err
		}
		var err error
		if f, err = os.OpenFile(filepath.Join(p.Dir, strings.ReplaceAll(dataset, ":", "-")+".ndjson"), os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600); err != nil {
			return err
		}
		p.files[dataset] = f
	}
	_, err := f.Write(body)
	return err
}

func (p *Preview) Complete(context.Context, string, string, int) error { return nil }

func (p *Preview) Close() {
	for _, f := range p.files {
		f.Close()
	}
}

// Discard verwirft alles (für check).
type Discard struct{}

func (Discard) Send(context.Context, string, []byte) error          { return nil }
func (Discard) Complete(context.Context, string, string, int) error { return nil }

func randHex(n int) string {
	b := make([]byte, n)
	rand.Read(b)
	return hex.EncodeToString(b)
}
