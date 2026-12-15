package domain

import (
	"errors"
	"fmt"
)

var ErrDuplicateEvent = errors.New("duplicate deposit event")

// ErrIdempotencyConflict means the event_id is already recorded with a different user, currency or
// amount. Such a message must never be credited and must never be silently acknowledged.
var ErrIdempotencyConflict = errors.New("event_id already recorded with a different payload")

// ErrPersistenceRejected means the database permanently rejected this deposit (a data or
// constraint error that retrying cannot fix). It must be dead-lettered, not retried forever.
var ErrPersistenceRejected = errors.New("deposit permanently rejected by the database")

// ErrSettlementInProgress means another replica held the settlement lock, so this run settled
// nothing on purpose. It is neither a failure nor a successful settlement.
var ErrSettlementInProgress = errors.New("another settlement run holds the settlement lock")

type InvalidMessageError struct {
	EventID string
	Reason  string
	Err     error
}

func (e *InvalidMessageError) Error() string {
	if e.EventID != "" {
		return fmt.Sprintf("invalid deposit message (event_id=%s): %s", e.EventID, e.Reason)
	}
	return fmt.Sprintf("invalid deposit message: %s", e.Reason)
}

func (e *InvalidMessageError) Unwrap() error {
	return e.Err
}

func NewInvalidMessageError(eventID, reason string, err error) *InvalidMessageError {
	return &InvalidMessageError{
		EventID: eventID,
		Reason:  reason,
		Err:     err,
	}
}
