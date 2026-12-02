package store

import (
	"database/sql"
	"errors"

	turso "turso.tech/database/tursogo"
)

// NotFound identifies a missing row while preserving its underlying error.
type NotFound struct{ Err error }

func (e *NotFound) Error() string { return "store: not found" }
func (e *NotFound) Unwrap() error { return e.Err }

// Conflict identifies a database constraint violation.
type Conflict struct{ Err error }

func (e *Conflict) Error() string { return "store: constraint conflict" }
func (e *Conflict) Unwrap() error { return e.Err }

func IsNotFound(err error) bool {
	var target *NotFound
	return errors.As(err, &target) || errors.Is(err, sql.ErrNoRows)
}

// Translate classifies driver errors without flattening their error chain.
func Translate(err error) error {
	if err == nil {
		return nil
	}
	var missing *NotFound
	var conflict *Conflict
	if errors.As(err, &missing) || errors.As(err, &conflict) {
		return err
	}
	if errors.Is(err, sql.ErrNoRows) {
		return &NotFound{Err: err}
	}
	if errors.Is(err, turso.ErrTursoConstraint) {
		return &Conflict{Err: err}
	}
	// SQLite-compatible drivers may expose the numeric extended result code.
	var coded interface{ Code() int }
	if errors.As(err, &coded) && coded.Code()&255 == 19 {
		return &Conflict{Err: err}
	}
	return err
}
