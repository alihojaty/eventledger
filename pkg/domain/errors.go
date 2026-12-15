package domain

import (
	"errors"
	"fmt"
)

var ErrDuplicateEvent = errors.New("duplicate deposit event")

// ErrIdempotencyConflict means the event_id is already recorded with a different user, currency or
// amount. Such a message must never be credited and must never be silently acknowledged.
var ErrIdempotencyConflict = errors.New("event_id already recorded with a different payload")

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
