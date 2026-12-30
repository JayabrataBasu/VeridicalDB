// Package sqlstate attaches PostgreSQL error codes to errors, so that clients
// can tell, for example, a duplicate key from a syntax error.
package sqlstate

import (
	"errors"
	"fmt"
)

// Error codes; see appendix A of the PostgreSQL manual.
const (
	NoActiveTransaction       = "25P01"
	FailedTransaction         = "25P02"
	ActiveTransaction         = "25001"
	InvalidSavepoint          = "3B001"
	UndefinedDatabase         = "3D000"
	UniqueViolation           = "23505"
	NotNullViolation          = "23502"
	ForeignKeyViolation       = "23503"
	CheckViolation            = "23514"
	SerializationFailure      = "40001"
	SyntaxError               = "42601"
	InsufficientPrivilege     = "42501"
	UndefinedTable            = "42P01"
	UndefinedColumn           = "42703"
	UndefinedFunction         = "42883"
	UndefinedObject           = "42704"
	UndefinedParameter        = "42P02"
	DuplicateTable            = "42P07"
	DuplicateColumn           = "42701"
	DuplicateObject           = "42710"
	DuplicateDatabase         = "42P04"
	DatatypeMismatch          = "42804"
	GroupingError             = "42803"
	DivisionByZero            = "22012"
	InvalidTextRepresentation = "22P02"
	InvalidDatetime           = "22007"
	NumericOutOfRange         = "22003"
	StringTooLong             = "22001"
	InvalidStatementName      = "26000"
	InvalidCursorName         = "34000"
	FeatureNotSupported       = "0A000"
	ProtocolViolation         = "08P01"
	StatementTooComplex       = "54001"
	InternalError             = "XX000"

	// Other is the code of an error that has none: the class of syntax errors
	// and access rule violations.
	Other = "42000"
)

// Error is an error with a code.
type Error struct {
	Code string
	err  error
}

func (e *Error) Error() string { return e.err.Error() }
func (e *Error) Unwrap() error { return e.err }

// Errorf is fmt.Errorf for an error with a code.
func Errorf(code, format string, args ...any) error {
	return &Error{Code: code, err: fmt.Errorf(format, args...)}
}

// Wrap gives err a code, unless it has one or is nil.
func Wrap(code string, err error) error {
	var coded *Error
	if err == nil || errors.As(err, &coded) {
		return err
	}
	return &Error{Code: code, err: err}
}

// Of returns the code of err.
func Of(err error) string {
	var coded *Error
	if errors.As(err, &coded) {
		return coded.Code
	}
	return Other
}
