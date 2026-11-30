// Package state hält den lokalen Stand in SQLite (/data/state.db): Hash je Zeile, Kopplung, letzter Lauf.
package state

import (
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"

	_ "modernc.org/sqlite"
)

type Store struct{ db *sql.DB }

// Change ist eine von Norto quittierte Änderung, die den Stand fortschreibt.
type Change struct {
	Key, Hash string
	Delete    bool
}

func Open(dir string) (*Store, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	db, err := sql.Open("sqlite", "file:"+filepath.Join(dir, "state.db")+"?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=temp_store(2)")
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1) // eine Verbindung, damit die TEMP-Tabelle seen bleibt
	_, err = db.Exec(`
		CREATE TABLE IF NOT EXISTS meta (k TEXT PRIMARY KEY, v TEXT NOT NULL);
		CREATE TABLE IF NOT EXISTS rows (dataset TEXT NOT NULL, key TEXT NOT NULL, hash TEXT NOT NULL, PRIMARY KEY (dataset, key)) WITHOUT ROWID;
		CREATE TEMP TABLE IF NOT EXISTS seen (key TEXT PRIMARY KEY) WITHOUT ROWID;`)
	if err != nil {
		db.Close()
		return nil, fmt.Errorf("state: %w", err)
	}
	os.Chmod(filepath.Join(dir, "state.db"), 0o600) // enthält den privaten Schlüssel
	return &Store{db}, nil
}

func (s *Store) Close() error { return s.db.Close() }

func (s *Store) Get(k string) string {
	var v string
	s.db.QueryRow(`SELECT v FROM meta WHERE k = ?`, k).Scan(&v)
	return v
}

// Set schreibt mehrere Werte in einem Rutsch: Set("a", "1", "b", "2").
func (s *Store) Set(kv ...string) error {
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for i := 0; i+1 < len(kv); i += 2 {
		if _, err := tx.Exec(`INSERT INTO meta (k, v) VALUES (?, ?) ON CONFLICT (k) DO UPDATE SET v = excluded.v`, kv[i], kv[i+1]); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// NextSeq zählt die laufende Nummer hoch und merkt sie sich, bevor gesendet wird. Lücken sind erlaubt, Wiederholungen nie.
func (s *Store) NextSeq() (int64, error) {
	n, _ := strconv.ParseInt(s.Get("sequence"), 10, 64)
	n++
	return n, s.Set("sequence", strconv.FormatInt(n, 10))
}

func (s *Store) ResetSeen() error {
	_, err := s.db.Exec(`DELETE FROM seen`)
	return err
}

// See merkt den Schlüssel als gelesen und liefert den gespeicherten Hash.
func (s *Store) See(dataset, key string) (hash string, known bool, err error) {
	if _, err = s.db.Exec(`INSERT OR IGNORE INTO seen (key) VALUES (?)`, key); err != nil {
		return
	}
	err = s.db.QueryRow(`SELECT hash FROM rows WHERE dataset = ? AND key = ?`, dataset, key).Scan(&hash)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, nil
	}
	return hash, err == nil, err
}

// Unseen liefert die Schlüssel, die im Stand stehen, in diesem Lauf aber nicht gelesen wurden.
// ponytail: alle Schlüssel im Speicher, reicht bis in die Hunderttausende; sonst seitenweise lesen.
func (s *Store) Unseen(dataset string) ([]string, error) {
	rows, err := s.db.Query(`SELECT key FROM rows WHERE dataset = ? AND key NOT IN (SELECT key FROM seen) ORDER BY key`, dataset)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var k string
		if err := rows.Scan(&k); err != nil {
			return nil, err
		}
		out = append(out, k)
	}
	return out, rows.Err()
}

// Apply schreibt den Stand für einen quittierten Block fort.
func (s *Store) Apply(dataset string, changes []Change) error {
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, c := range changes {
		if c.Delete {
			_, err = tx.Exec(`DELETE FROM rows WHERE dataset = ? AND key = ?`, dataset, c.Key)
		} else {
			_, err = tx.Exec(`INSERT INTO rows (dataset, key, hash) VALUES (?, ?, ?) ON CONFLICT (dataset, key) DO UPDATE SET hash = excluded.hash`, dataset, c.Key, c.Hash)
		}
		if err != nil {
			return err
		}
	}
	return tx.Commit()
}

// Count liefert die Zahl der Zeilen im Stand je Datensatz.
func (s *Store) Count(dataset string) int {
	var n int
	s.db.QueryRow(`SELECT count(*) FROM rows WHERE dataset = ?`, dataset).Scan(&n)
	return n
}
