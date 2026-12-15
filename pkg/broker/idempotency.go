package broker

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

const (
	// IdempotencyBucket is the JetStream KV bucket that binds every Idempotency-Key (event_id) to
	// the fingerprint of the first payload it was used with.
	IdempotencyBucket = "DEPOSIT_IDEMPOTENCY"
	// MinIdempotencyTTL keeps keys at least as long as the stream's deduplication window.
	MinIdempotencyTTL = DeduplicationWindow
	// DefaultIdempotencyTTL is how long a key stays bound to its payload.
	DefaultIdempotencyTTL = 24 * time.Hour
)

// IdempotencyStore is a durable, cluster-wide record of which payload each event_id was first
// used with. Unlike the per-replica in-memory guards it survives restarts and is shared by every
// publisher replica, so "same key, different payload" is rejected consistently.
type IdempotencyStore struct {
	kv jetstream.KeyValue
}

// EnsureIdempotencyStore creates (or updates) the KV bucket and returns a store backed by it.
func (b *NATSBroker) EnsureIdempotencyStore(ctx context.Context, ttl time.Duration) (*IdempotencyStore, error) {
	if ttl < MinIdempotencyTTL {
		ttl = MinIdempotencyTTL
	}
	kv, err := b.js.CreateOrUpdateKeyValue(ctx, jetstream.KeyValueConfig{
		Bucket:      IdempotencyBucket,
		Description: "Idempotency-Key -> payload fingerprint of the first accepted deposit",
		History:     1,
		TTL:         ttl,
		Storage:     jetstream.FileStorage,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to create or update KV bucket %s: %w", IdempotencyBucket, err)
	}
	return &IdempotencyStore{kv: kv}, nil
}

// idempotencyKVKey maps an event_id (which may contain ':') onto the KV key alphabet.
func idempotencyKVKey(eventID string) string {
	sum := sha256.Sum256([]byte(eventID))
	return hex.EncodeToString(sum[:])
}

// Claim binds eventID to fingerprint. It reports true when the key is new or already bound to the
// same fingerprint (a retry), and false when the key is bound to a different payload.
func (s *IdempotencyStore) Claim(ctx context.Context, eventID, fingerprint string) (bool, error) {
	key := idempotencyKVKey(eventID)

	for attempt := 0; attempt < 3; attempt++ {
		if _, err := s.kv.Create(ctx, key, []byte(fingerprint)); err == nil {
			return true, nil
		} else if !errors.Is(err, jetstream.ErrKeyExists) {
			return false, fmt.Errorf("failed to claim idempotency key: %w", err)
		}

		entry, err := s.kv.Get(ctx, key)
		if errors.Is(err, jetstream.ErrKeyNotFound) {
			continue // expired between Create and Get; claim it again
		}
		if err != nil {
			return false, fmt.Errorf("failed to read idempotency key: %w", err)
		}
		return string(entry.Value()) == fingerprint, nil
	}
	return false, errors.New("idempotency key kept expiring while being claimed")
}
