package domain

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/shopspring/decimal"
)

const (
	CurrencyUSDT = "USDT"
	CurrencyBTC  = "BTC"
	CurrencyIRT  = "IRT"

	MinUserID = 1
	MaxUserID = 20

	MinEventIDLen       = 1
	MaxEventIDLen       = 128
	MaxDecimalScale     = 18
	MaxDecimalPrecision = 36
)

// Pre-computed upper bound for NUMERIC(36, 18) to avoid allocating a new big.Int on every request.
var maxAllowedAmount = decimal.New(1, MaxDecimalPrecision-MaxDecimalScale)

// created_at bounds: events from before this system existed, or further in the future than normal
// clock skew allows, are malformed (and far-future values are outside what the ledger can store).
var MinCreatedAt = time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)

const MaxCreatedAtSkew = time.Hour

type DepositEvent struct {
	EventID   string          `json:"event_id"`
	UserID    int             `json:"user_id"`
	Currency  string          `json:"currency"`
	Amount    decimal.Decimal `json:"amount"`
	CreatedAt time.Time       `json:"created_at"`
}

type DLQMessage struct {
	EventID        string    `json:"event_id"`
	ErrorCode      string    `json:"error_code"`
	SourceStream   string    `json:"source_stream"`
	Subject        string    `json:"subject"`
	StreamSequence uint64    `json:"stream_sequence"`
	OriginalEvent  string    `json:"original_event"`
	Reason         string    `json:"reason"`
	Timestamp      time.Time `json:"timestamp"`
}

type LedgerDiscrepancy struct {
	UserID          int             `json:"user_id"`
	Currency        string          `json:"currency"`
	ExpectedBalance decimal.Decimal `json:"expected_balance"`
	ActualBalance   decimal.Decimal `json:"actual_balance"`
	Difference      decimal.Decimal `json:"difference"`
}

// ValidateEventID checks length (1..128) and allowed characters (alphanumeric and -_:. ).
func ValidateEventID(eventID string) error {
	if strings.TrimSpace(eventID) == "" {
		return fmt.Errorf("event_id is required")
	}
	n := len(eventID)
	if n < MinEventIDLen || n > MaxEventIDLen {
		return fmt.Errorf("event_id length must be between %d and %d characters", MinEventIDLen, MaxEventIDLen)
	}
	for i := 0; i < n; i++ {
		c := eventID[i]
		if (c >= 'a' && c <= 'z') ||
			(c >= 'A' && c <= 'Z') ||
			(c >= '0' && c <= '9') ||
			c == '-' || c == '_' || c == ':' || c == '.' {
			continue
		}
		return fmt.Errorf("event_id contains invalid characters (must be alphanumeric or -_:.)")
	}
	return nil
}

// ParseAndValidateAmount ensures the amount is a valid positive decimal string with at most 18 fractional digits.
func ParseAndValidateAmount(rawAmount string) (decimal.Decimal, error) {
	trimmed := strings.TrimSpace(rawAmount)
	if trimmed == "" {
		return decimal.Zero, fmt.Errorf("amount is required")
	}

	amt, err := decimal.NewFromString(trimmed)
	if err != nil {
		return decimal.Zero, fmt.Errorf("amount must be a valid decimal string: %w", err)
	}
	if strings.ContainsAny(trimmed, "eE") {
		return decimal.Zero, fmt.Errorf("amount must be in standard decimal format without scientific notation")
	}
	if !amt.IsPositive() {
		return decimal.Zero, fmt.Errorf("amount must be strictly greater than zero")
	}
	if amt.Exponent() < -MaxDecimalScale {
		// Trailing zeros beyond the 18th decimal ("1.0000000000000000000") do not change the value
		// and are accepted; any significant digit beyond it is rejected (never rounded).
		truncated := amt.Truncate(MaxDecimalScale)
		if !truncated.Equal(amt) {
			return decimal.Zero, fmt.Errorf("amount precision exceeds maximum %d decimal places", MaxDecimalScale)
		}
		amt = truncated
	}
	if amt.GreaterThanOrEqual(maxAllowedAmount) {
		return decimal.Zero, fmt.Errorf("amount exceeds maximum allowed limit")
	}
	return amt, nil
}

// ValidateUserID checks that user_id falls within the allowed range.
func ValidateUserID(userID int) error {
	if userID < MinUserID || userID > MaxUserID {
		return fmt.Errorf("user_id must be between %d and %d", MinUserID, MaxUserID)
	}
	return nil
}

// ValidateCurrency checks that currency is supported.
func ValidateCurrency(currency string) error {
	switch currency {
	case CurrencyUSDT, CurrencyBTC, CurrencyIRT:
		return nil
	default:
		return fmt.Errorf("unsupported currency %q", currency)
	}
}

// NewValidatedDepositEvent constructs and validates a DepositEvent from raw inputs (used by Gateway & Publisher gRPC).
func NewValidatedDepositEvent(
	eventID string,
	userID int,
	currency string,
	rawAmount string,
	createdAt time.Time,
) (*DepositEvent, error) {
	if err := ValidateEventID(eventID); err != nil {
		return nil, NewInvalidMessageError(eventID, err.Error(), err)
	}
	if err := ValidateUserID(userID); err != nil {
		return nil, NewInvalidMessageError(eventID, err.Error(), err)
	}
	if err := ValidateCurrency(currency); err != nil {
		return nil, NewInvalidMessageError(eventID, err.Error(), err)
	}
	amt, err := ParseAndValidateAmount(rawAmount)
	if err != nil {
		return nil, NewInvalidMessageError(eventID, err.Error(), err)
	}
	if createdAt.IsZero() {
		return nil, NewInvalidMessageError(eventID, "created_at is required", nil)
	}
	if createdAt.Before(MinCreatedAt) || createdAt.After(time.Now().Add(MaxCreatedAtSkew)) {
		return nil, NewInvalidMessageError(eventID,
			fmt.Sprintf("created_at must be between %s and %s from now", MinCreatedAt.Format(time.RFC3339), MaxCreatedAtSkew), nil)
	}

	return &DepositEvent{
		EventID:   eventID,
		UserID:    userID,
		Currency:  currency,
		Amount:    amt,
		CreatedAt: createdAt.UTC(),
	}, nil
}

// rawDepositEventJSON enforces that "amount" in JSON is strictly a JSON string (not a float/number).
type rawDepositEventJSON struct {
	EventID   string          `json:"event_id"`
	UserID    int             `json:"user_id"`
	Currency  string          `json:"currency"`
	Amount    json.RawMessage `json:"amount"`
	CreatedAt time.Time       `json:"created_at"`
}

// UnquoteJSONStringFast extracts a JSON string literal without spawning a second json.Unmarshal state machine
// when the string contains no escape sequences.
func UnquoteJSONStringFast(raw json.RawMessage) (string, error) {
	if len(raw) < 2 || raw[0] != '"' || raw[len(raw)-1] != '"' {
		return "", fmt.Errorf("not a JSON string")
	}
	inner := raw[1 : len(raw)-1]
	if bytes.IndexByte(inner, '\\') == -1 && bytes.IndexByte(inner, '"') == -1 {
		return string(inner), nil
	}
	var s string
	if err := json.Unmarshal(raw, &s); err != nil {
		return "", err
	}
	return s, nil
}

// ParseAndValidateDepositEvent parses raw JSON bytes and validates all domain rules.
func ParseAndValidateDepositEvent(data []byte) (*DepositEvent, error) {
	if len(bytes.TrimSpace(data)) == 0 {
		return nil, NewInvalidMessageError("", "empty message payload", nil)
	}

	var raw rawDepositEventJSON
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&raw); err != nil {
		return nil, NewInvalidMessageError("", fmt.Sprintf("malformed JSON payload: %v", err), err)
	}
	if dec.More() || dec.Decode(&struct{}{}) != io.EOF {
		return nil, NewInvalidMessageError(raw.EventID, "malformed JSON payload: unexpected trailing data", nil)
	}

	if len(raw.Amount) < 2 || raw.Amount[0] != '"' || raw.Amount[len(raw.Amount)-1] != '"' {
		return nil, NewInvalidMessageError(raw.EventID, "amount must be a JSON string", nil)
	}

	amountStr, err := UnquoteJSONStringFast(raw.Amount)
	if err != nil {
		return nil, NewInvalidMessageError(raw.EventID, "invalid amount string", err)
	}

	return NewValidatedDepositEvent(raw.EventID, raw.UserID, raw.Currency, amountStr, raw.CreatedAt)
}
