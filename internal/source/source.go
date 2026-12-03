// Package source reads rows from the customer's system. New sources go in their own file behind Source.
package source

import (
	"context"
	"database/sql"
	"fmt"
	"iter"
	"strings"

	"github.com/Friedrich-X/norto-connector/internal/config"
)

// Row is one source row, column names in lower case.
type Row map[string]any

type Source interface {
	Rows(ctx context.Context, ds config.Dataset) iter.Seq2[Row, error]
	Close() error
}

// Open connects to the source from .env.
func Open(e config.Env) (Source, error) {
	var driver, dsn string
	switch e.Driver {
	case "sqlserver":
		driver, dsn = "sqlserver", sqlserverDSN(e)
	case "postgres":
		driver, dsn = "pgx", postgresDSN(e)
	default:
		return nil, fmt.Errorf("source %q is not supported yet", e.Driver)
	}
	db, err := sql.Open(driver, dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	// Postgres can enforce read-only transactions, go-mssqldb cannot; there only the login protects.
	return &sqlSource{db: db, readOnly: e.Driver == "postgres"}, nil
}

type sqlSource struct {
	db       *sql.DB
	readOnly bool
}

func (s *sqlSource) Close() error { return s.db.Close() }

// Rows streams the rows; only one is in memory at a time.
func (s *sqlSource) Rows(ctx context.Context, ds config.Dataset) iter.Seq2[Row, error] {
	return func(yield func(Row, error) bool) {
		if err := config.ValidateQuery(ds.Query); err != nil { // again, in case Open is used without Load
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
				r[strings.ToLower(c)] = vals[i] // Scan into *any copies []byte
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
