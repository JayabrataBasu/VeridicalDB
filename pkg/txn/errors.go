package txn

import (
	"errors"

	"github.com/JayabrataBasu/VeridicalDB/pkg/sqlstate"
)

var (
	// ErrTxNotFound is returned when a transaction ID is not found.
	ErrTxNotFound = errors.New("transaction not found")

	// ErrTxNotActive is returned when trying to commit/abort a non-active transaction.
	ErrTxNotActive = errors.New("transaction is not active")

	// ErrTxAborted is returned when an operation is attempted on an aborted transaction.
	ErrTxAborted = errors.New("transaction has been aborted")

	// ErrSerializationFailure is returned when a transaction cannot be serialized
	// (e.g., write-write conflict in serializable isolation).
	ErrSerializationFailure = sqlstate.Errorf(sqlstate.SerializationFailure, "serialization failure")

	// ErrDeadlock is returned when transactions wait for each other.
	ErrDeadlock = sqlstate.Errorf("40P01", "deadlock detected: another transaction is waiting for this one")

	// ErrLockTimeout is returned when another transaction does not end in time.
	ErrLockTimeout = sqlstate.Errorf("55P03", "gave up waiting for another transaction that is changing the same row")

	// ErrTupleNotVisible is returned when a tuple is not visible to the current transaction.
	ErrTupleNotVisible = errors.New("tuple not visible")
)

// BusyError says that something cannot be decided until another transaction
// ends. It is a serialization failure to those that do not wait.
type BusyError struct{ With TxID }

func (e *BusyError) Error() string {
	return "could not serialize access: another transaction is changing the same row"
}

func (e *BusyError) Unwrap() error { return ErrSerializationFailure }
