// Package source liest Zeilen aus dem System des Kunden. Neue Quellen kommen als eigene Datei hinter Source.
package source

import (
	"context"
	"database/sql"
	"fmt"
	"iter"
	"strings"

	"github.com/Friedrich-X/norto-connector/internal/config"
)

// Row ist eine Zeile der Quelle, Spaltennamen klein geschrieben.
type Row map[string]any

type Source interface {
	Rows(ctx context.Context, ds config.Dataset) iter.Seq2[Row, error]
	Close() error
}

// Open verbindet zur Quelle aus der .env.
func Open(e config.Env) (Source, error) {
	var driver, dsn string
	switch e.Driver {
	case "sqlserver":
		driver, dsn = "sqlserver", sqlserverDSN(e)
	case "postgres":
		driver, dsn = "pgx", postgresDSN(e)
	default:
		return nil, fmt.Errorf("Quelle %q gibt es noch nicht", e.Driver)
	}
	db, err := sql.Open(driver, dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	// Postgres kann lesende Transaktionen erzwingen, go-mssqldb nicht; dort zählt allein der Login.
	return &sqlSource{db: db, readOnly: e.Driver == "postgres"}, nil
}

type sqlSource struct {
	db       *sql.DB
	readOnly bool
}

func (s *sqlSource) Close() error { return s.db.Close() }

// Rows lässt die Zeilen strömen, es liegt immer nur eine im Speicher.
func (s *sqlSource) Rows(ctx context.Context, ds config.Dataset) iter.Seq2[Row, error] {
	return func(yield func(Row, error) bool) {
		if err := config.ValidateQuery(ds.Query); err != nil { // nochmal, falls jemand Open ohne Load nutzt
			yield(nil, err)
			return
		}
		var q interface {
			QueryContext(context.Context, string, ...any) (*sql.Rows, error)
		} = s.db
		if s.readOnly {
			tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
			if err != nil {
				yield(nil, err)
				return
			}
			defer tx.Rollback()
			q = tx
		}
		rows, err := q.QueryContext(ctx, ds.Query)
		if err != nil {
			yield(nil, err)
			return
		}
		defer rows.Close()
		cols, err := rows.Columns()
		if err != nil {
			yield(nil, err)
			return
		}
		vals := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		for rows.Next() {
			if err := rows.Scan(ptrs...); err != nil {
				yield(nil, err)
				return
			}
			r := make(Row, len(cols))
			for i, c := range cols {
				r[strings.ToLower(c)] = vals[i] // Scan in *any kopiert []byte
			}
			if !yield(r, nil) {
				return
			}
		}
		if err := rows.Err(); err != nil {
			yield(nil, err)
		}
	}
}
