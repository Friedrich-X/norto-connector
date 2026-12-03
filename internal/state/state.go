// Package state keeps the local state in SQLite (/data/state.db): hash per row, enrollment, last run.
package state

import (
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"

	_ "modernc.org/sqlite"
)

type Store struct{ db *sql.DB }

// Change is a change acknowledged by Norto that advances the state.
type Change struct {
	Key, Hash string
	Delete    bool
}

func Open(dir string) (*Store, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	os.Chmod(dir, 0o700) // also an existing volume
	// state.db holds the private key. Create it 0600 first: SQLite gives -wal and -shm the same mode.
	path := filepath.Join(dir, "state.db")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	f.Close()
	os.Chmod(path, 0o600)
	db, err := sql.Open("sqlite", "file:"+path+"?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=temp_store(2)")
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1) // one connection, so the TEMP table seen survives
	_, err = db.Exec(`
		CREATE TABLE IF NOT EXISTS meta (k TEXT PRIMARY KEY, v TEXT NOT NULL);
		CREATE TABLE IF NOT EXISTS rows (dataset TEXT NOT NULL, key TEXT NOT NULL, hash TEXT NOT NULL, PRIMARY KEY (dataset, key)) WITHOUT ROWID;
		CREATE TEMP TABLE IF NOT EXISTS seen (key TEXT PRIMARY KEY) WITHOUT ROWID;`)
	if err != nil {
		db.Close()
		return nil, fmt.Errorf("state: %w", err)
	}
	return &Store{db}, nil
}

// Lock holds dir for one run, so "once" next to "run" never uses the same sequence. Waits until free.
func Lock(dir string) (unlock func(), err error) {
	f, err := os.OpenFile(filepath.Join(dir, "lock"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX); err != nil {
		f.Close()
		return nil, err
	}
	return func() { f.Close() }, nil // closing releases the lock
}

func (s *Store) Close() error { return s.db.Close() }

func (s *Store) Get(k string) string {
	var v string
	s.db.QueryRow(`SELECT v FROM meta WHERE k = ?`, k).Scan(&v)
	return v
}

// Set writes several values at once: Set("a", "1", "b", "2").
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

// NextSeq increments the sequence in one step and stores it before sending. Gaps are fine, repeats never.
func (s *Store) NextSeq() (n int64, err error) {
	err = s.db.QueryRow(`INSERT INTO meta (k, v) VALUES ('sequence', '1')
		ON CONFLICT (k) DO UPDATE SET v = CAST(CAST(v AS INTEGER) + 1 AS TEXT) RETURNING CAST(v AS INTEGER)`).Scan(&n)
	return n, err
}

func (s *Store) ResetSeen() error {
	_, err := s.db.Exec(`DELETE FROM seen`)
	return err
}

// See marks the key as read and returns the stored hash.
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

// Unseen returns the keys in the state that were not read in this run.
// All keys in memory: fine up to hundreds of thousands; page through them beyond that.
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

// Apply advances the state for an acknowledged batch.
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

// Count returns the number of rows in the state per dataset.
func (s *Store) Count(dataset string) int {
	var n int
	s.db.QueryRow(`SELECT count(*) FROM rows WHERE dataset = ?`, dataset).Scan(&n)
	return n
}
