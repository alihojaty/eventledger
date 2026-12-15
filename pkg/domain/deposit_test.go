package domain

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/shopspring/decimal"
)

func TestParseAndValidateDepositEvent(t *testing.T) {
	tests := []struct {
		name           string
		payload        string
		wantErr        bool
		expectedReason string
		expectedAmount string
	}{
		{
			name: "Valid USDT deposit event",
			payload: `{
				"event_id": "evt-1001",
				"user_id": 7,
				"currency": "USDT",
				"amount": "125.50",
				"created_at": "2026-10-04T10:00:00Z"
			}`,
			wantErr:        false,
			expectedAmount: "125.5",
		},
		{
			name: "Valid BTC deposit with high precision (8 decimals)",
			payload: `{
				"event_id": "evt-1002",
				"user_id": 20,
				"currency": "BTC",
				"amount": "0.00045678",
				"created_at": "2026-10-04T10:00:00Z"
			}`,
			wantErr:        false,
			expectedAmount: "0.00045678",
		},
		{
			name: "Valid IRT deposit at lower user_id boundary (1)",
			payload: `{
				"event_id": "evt-1003",
				"user_id": 1,
				"currency": "IRT",
				"amount": "50000000",
				"created_at": "2026-10-04T10:00:00Z"
			}`,
			wantErr:        false,
			expectedAmount: "50000000",
		},
		{
			name:           "Invalid - Empty payload",
			payload:        `   `,
			wantErr:        true,
			expectedReason: "empty message payload",
		},
		{
			name:           "Invalid - Corrupted JSON syntax",
			payload:        `{"event_id": "evt-bad", "user_id": 7, broken_json`,
			wantErr:        true,
			expectedReason: "malformed JSON payload",
		},
		{
			name: "Invalid - Non-numeric amount string",
			payload: `{
				"event_id": "evt-1004",
				"user_id": 5,
				"currency": "USDT",
				"amount": "not-a-number",
				"created_at": "2026-10-04T10:00:00Z"
			}`,
			wantErr:        true,
			expectedReason: "amount must be a valid decimal string",
		},
		{
			name: "Invalid - Empty event_id",
			payload: `{
				"event_id": "   ",
				"user_id": 7,
				"currency": "USDT",
				"amount": "100.00",
				"created_at": "2026-10-04T10:00:00Z"
			}`,
			wantErr:        true,
			expectedReason: "event_id is required",
		},
		{
			name: "Invalid - user_id less than 1 (0)",
			payload: `{
				"event_id": "evt-1005",
				"user_id": 0,
				"currency": "USDT",
				"amount": "100.00",
				"created_at": "2026-10-04T10:00:00Z"
			}`,
			wantErr:        true,
			expectedReason: "user_id must be between 1 and 20",
		},
		{
			name: "Invalid - user_id greater than 20 (21)",
			payload: `{
				"event_id": "evt-1006",
				"user_id": 21,
				"currency": "USDT",
				"amount": "100.00",
				"created_at": "2026-10-04T10:00:00Z"
			}`,
			wantErr:        true,
			expectedReason: "user_id must be between 1 and 20",
		},
		{
			name: "Invalid - Unsupported currency (DOGE)",
			payload: `{
				"event_id": "evt-1007",
				"user_id": 10,
				"currency": "DOGE",
				"amount": "100.00",
				"created_at": "2026-10-04T10:00:00Z"
			}`,
			wantErr:        true,
			expectedReason: "unsupported currency",
		},
		{
			name: "Invalid - Zero amount",
			payload: `{
				"event_id": "evt-1008",
				"user_id": 10,
				"currency": "USDT",
				"amount": "0",
				"created_at": "2026-10-04T10:00:00Z"
			}`,
			wantErr:        true,
			expectedReason: "amount must be strictly greater than zero",
		},
		{
			name: "Invalid - Negative amount",
			payload: `{
				"event_id": "evt-1009",
				"user_id": 10,
				"currency": "USDT",
				"amount": "-50.25",
				"created_at": "2026-10-04T10:00:00Z"
			}`,
			wantErr:        true,
			expectedReason: "amount must be strictly greater than zero",
		},
		{
			name: "Invalid - Exceeds 18 decimal places",
			payload: `{
				"event_id": "evt-1010",
				"user_id": 10,
				"currency": "BTC",
				"amount": "0.1234567890123456789",
				"created_at": "2026-10-04T10:00:00Z"
			}`,
			wantErr:        true,
			expectedReason: "amount precision exceeds maximum 18 decimal places",
		},
		{
			name: "Invalid - Exceeds maximum allowed limit",
			payload: `{
				"event_id": "evt-1011",
				"user_id": 10,
				"currency": "IRT",
				"amount": "1000000000000000000",
				"created_at": "2026-10-04T10:00:00Z"
			}`,
			wantErr:        true,
			expectedReason: "amount exceeds maximum allowed limit",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			event, err := ParseAndValidateDepositEvent([]byte(tt.payload))

			if tt.wantErr {
				if err == nil {
					t.Fatalf("expected error containing %q, but got nil", tt.expectedReason)
				}

				var invalidErr *InvalidMessageError
				if !errors.As(err, &invalidErr) {
					t.Fatalf("expected error of type *InvalidMessageError, got %T (%v)", err, err)
				}
				if !strings.Contains(invalidErr.Reason, tt.expectedReason) {
					t.Errorf("expected error reason containing %q, got %q", tt.expectedReason, invalidErr.Reason)
				}
				return
			}

			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			expectedDec, _ := decimal.NewFromString(tt.expectedAmount)
			if !event.Amount.Equal(expectedDec) {
				t.Errorf("expected amount %s, got %s", expectedDec.String(), event.Amount.String())
			}
		})
	}
}

func TestSentinelDuplicateError(t *testing.T) {
	wrappedErr := errors.Join(ErrDuplicateEvent)
	if !errors.Is(wrappedErr, ErrDuplicateEvent) {
		t.Fatalf("expected errors.Is to detect ErrDuplicateEvent")
	}
}

func TestParseAndValidateAmount_TrailingZerosBeyondScale(t *testing.T) {
	amt, err := ParseAndValidateAmount("1.0000000000000000000000")
	if err != nil {
		t.Fatalf("trailing zeros beyond 18 decimals must be accepted: %v", err)
	}
	if amt.String() != "1" || amt.Exponent() < -MaxDecimalScale {
		t.Fatalf("expected value 1 with at most 18 decimals, got %s (exp %d)", amt, amt.Exponent())
	}
	if _, err := ParseAndValidateAmount("1.0000000000000000001"); err == nil {
		t.Fatal("a significant 19th decimal must still be rejected")
	}
	if _, err := ParseAndValidateAmount("0.000000000000000001"); err != nil {
		t.Fatalf("the smallest unit (1e-18) must be accepted: %v", err)
	}
}

func TestNewValidatedDepositEvent_CreatedAtBounds(t *testing.T) {
	cases := map[string]struct {
		at time.Time
		ok bool
	}{
		"now":             {time.Now(), true},
		"last year":       {time.Now().AddDate(-1, 0, 0), true},
		"small skew":      {time.Now().Add(5 * time.Minute), true},
		"before 2000":     {time.Date(1999, 12, 31, 0, 0, 0, 0, time.UTC), false},
		"far future":      {time.Now().AddDate(10, 0, 0), false},
		"beyond max skew": {time.Now().Add(2 * time.Hour), false},
	}
	for name, tc := range cases {
		_, err := NewValidatedDepositEvent("evt-ts", 1, CurrencyUSDT, "1", tc.at)
		if (err == nil) != tc.ok {
			t.Errorf("%s: err=%v, want ok=%v", name, err, tc.ok)
		}
	}
}
