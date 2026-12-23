package postgres_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"testing"
	"time"

	"github.com/pragathijp/orderflow/internal/platform/postgres"
)

func TestPostgresQuarantineStoresBoundedPrefixesAndChecksDuplicates(t *testing.T) {
	pool, _ := testPostgresStore(t)
	quarantine := postgres.NewQuarantine(pool, 3*time.Second)
	ctx := context.Background()
	limit := postgres.MaxQuarantinePayloadBytes

	testValue := func(t *testing.T, offset int64, key, payload []byte, wantPayloadTruncated, wantKeyTruncated bool) {
		t.Helper()
		duplicate, err := quarantine.Store(ctx, "pricing-worker", "order.lifecycle.v1", 2, offset, key, payload, "malformed_event", "invalid Kafka record")
		if err != nil || duplicate {
			t.Fatalf("first quarantine duplicate=%v err=%v", duplicate, err)
		}
		payloadHash := sha256.Sum256(payload)
		keyHash := sha256.Sum256(key)
		var storedKey, storedPayload, storedPayloadHash, storedKeyHash []byte
		var payloadSize, keySize int64
		var payloadTruncated, keyTruncated bool
		var reasonCode string
		if err := pool.QueryRow(ctx, `SELECT message_key,raw_payload,payload_hash,original_payload_size,payload_truncated,key_hash,original_key_size,key_truncated,reason_code
			FROM consumer_quarantine WHERE consumer_name='pricing-worker' AND topic='order.lifecycle.v1' AND partition_id=2 AND offset_id=$1`, offset).
			Scan(&storedKey, &storedPayload, &storedPayloadHash, &payloadSize, &payloadTruncated, &storedKeyHash, &keySize, &keyTruncated, &reasonCode); err != nil {
			t.Fatal(err)
		}
		wantPayload := payload
		if len(wantPayload) > limit {
			wantPayload = wantPayload[:limit]
		}
		wantKey := key
		if len(wantKey) > limit {
			wantKey = wantKey[:limit]
		}
		wantReason := "malformed_event"
		if wantPayloadTruncated || wantKeyTruncated {
			wantReason = "oversized_record"
		}
		if !bytes.Equal(storedPayload, wantPayload) || payloadSize != int64(len(payload)) || !bytes.Equal(storedPayloadHash, payloadHash[:]) || payloadTruncated != wantPayloadTruncated {
			t.Fatalf("payload storage mismatch: stored_len=%d original=%d truncated=%v", len(storedPayload), payloadSize, payloadTruncated)
		}
		if !bytes.Equal(storedKey, wantKey) || keySize != int64(len(key)) || !bytes.Equal(storedKeyHash, keyHash[:]) || keyTruncated != wantKeyTruncated {
			t.Fatalf("key storage mismatch: stored_len=%d original=%d truncated=%v", len(storedKey), keySize, keyTruncated)
		}
		if reasonCode != wantReason {
			t.Fatalf("reason code=%q want=%q", reasonCode, wantReason)
		}
	}

	belowPayload := bytes.Repeat([]byte{0x11}, limit-1)
	testValue(t, 80, []byte("below-key"), belowPayload, false, false)
	if _, err := quarantine.Store(ctx, "pricing-worker", "order.lifecycle.v1", 2, 80, []byte("below-key"), belowPayload, "different_reason", "reason changed"); !errors.Is(err, postgres.ErrQuarantineConflict) {
		t.Fatalf("changed reason code was not rejected: %v", err)
	}
	exactPayload := bytes.Repeat([]byte{0x22}, limit)
	testValue(t, 81, []byte("exact-key"), exactPayload, false, false)
	largePayload := append(bytes.Repeat([]byte{0x33}, limit), []byte("payload-suffix-a")...)
	testValue(t, 82, []byte("large-value-key"), largePayload, true, false)

	duplicate, err := quarantine.Store(ctx, "pricing-worker", "order.lifecycle.v1", 2, 82, []byte("large-value-key"), largePayload, "malformed_event", "redelivery")
	if err != nil || !duplicate {
		t.Fatalf("identical oversized redelivery duplicate=%v err=%v", duplicate, err)
	}
	changedSuffix := append(bytes.Repeat([]byte{0x33}, limit), []byte("payload-suffix-b")...)
	if _, err := quarantine.Store(ctx, "pricing-worker", "order.lifecycle.v1", 2, 82, []byte("large-value-key"), changedSuffix, "malformed_event", "suffix changed"); !errors.Is(err, postgres.ErrQuarantineConflict) {
		t.Fatalf("changed suffix with same prefix was not rejected: %v", err)
	}
	changedSize := append(bytes.Repeat([]byte{0x33}, limit), []byte("payload-suffix-a!")...)
	if _, err := quarantine.Store(ctx, "pricing-worker", "order.lifecycle.v1", 2, 82, []byte("large-value-key"), changedSize, "malformed_event", "size changed"); !errors.Is(err, postgres.ErrQuarantineConflict) {
		t.Fatalf("changed original size was not rejected: %v", err)
	}
	if _, err := quarantine.Store(ctx, "pricing-worker", "order.lifecycle.v1", 2, 82, []byte("different-key"), largePayload, "malformed_event", "key changed"); !errors.Is(err, postgres.ErrQuarantineConflict) {
		t.Fatalf("changed key was not rejected: %v", err)
	}

	exactKey := bytes.Repeat([]byte{0x44}, limit)
	testValue(t, 83, exactKey, []byte("small-payload"), false, false)
	largeKey := append(bytes.Repeat([]byte{0x55}, limit), []byte("key-suffix-a")...)
	testValue(t, 84, largeKey, []byte("small-payload"), false, true)
	keyDuplicate, err := quarantine.Store(ctx, "pricing-worker", "order.lifecycle.v1", 2, 84, largeKey, []byte("small-payload"), "some_other_reason", "redelivery")
	if err != nil || !keyDuplicate {
		t.Fatalf("identical oversized key redelivery duplicate=%v err=%v", keyDuplicate, err)
	}
	changedKeySuffix := append(bytes.Repeat([]byte{0x55}, limit), []byte("key-suffix-b")...)
	if _, err := quarantine.Store(ctx, "pricing-worker", "order.lifecycle.v1", 2, 84, changedKeySuffix, []byte("small-payload"), "malformed_event", "key suffix changed"); !errors.Is(err, postgres.ErrQuarantineConflict) {
		t.Fatalf("changed key suffix with same prefix was not rejected: %v", err)
	}
}

func TestPostgresQuarantineDatabaseFailureIsNotDurable(t *testing.T) {
	pool, _ := testPostgresStore(t)
	quarantine := postgres.NewQuarantine(pool, 3*time.Second)
	if _, err := pool.Exec(context.Background(), `CREATE FUNCTION reject_quarantine_test() RETURNS trigger AS $$ BEGIN RAISE EXCEPTION 'forced quarantine failure'; END; $$ LANGUAGE plpgsql`); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(context.Background(), `CREATE TRIGGER reject_quarantine BEFORE INSERT ON consumer_quarantine FOR EACH ROW EXECUTE FUNCTION reject_quarantine_test()`); err != nil {
		t.Fatal(err)
	}
	largePayload := bytes.Repeat([]byte{0x7f}, postgres.MaxQuarantinePayloadBytes+1)
	largeKey := bytes.Repeat([]byte{0x6f}, postgres.MaxQuarantinePayloadBytes+1)
	if _, err := quarantine.Store(context.Background(), "pricing-worker", "orders", 0, 2, largeKey, largePayload, "malformed_event", "invalid oversized record"); err == nil {
		t.Fatal("quarantine database failure was reported as success")
	}
	var count int
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM consumer_quarantine`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatalf("failed quarantine transaction left %d rows", count)
	}
}
