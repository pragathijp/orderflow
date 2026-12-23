package postgres_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"testing"
	"time"

	"github.com/pragathijp/orderflow/internal/platform/postgres"
)

func TestPostgresOversizedQuarantineMigrationPreservesLegacyRowsAndConstraints(t *testing.T) {
	pool := testPostgresPoolBeforePricingRecovery(t)
	applyMigration(t, pool, "000005_pricing_worker_recovery.sql")
	applyMigration(t, pool, "000006_pricing_dispatch_claim.sql")

	legacyKey := []byte("legacy-order-key")
	legacyPayload := []byte("legacy complete quarantine bytes")
	legacyHash := sha256.Sum256(legacyPayload)
	if _, err := pool.Exec(context.Background(), `INSERT INTO consumer_quarantine(consumer_name,topic,partition_id,offset_id,message_key,raw_payload,payload_hash,original_payload_size,reason_code,reason_detail)
		VALUES('legacy-consumer','orders',0,12,$1,$2,$3,$4,'malformed_event','legacy record')`, legacyKey, legacyPayload, legacyHash[:], len(legacyPayload)); err != nil {
		t.Fatal(err)
	}
	applyMigration(t, pool, "000007_oversized_quarantine.sql")

	var storedKey, storedPayload, storedPayloadHash, storedKeyHash []byte
	var payloadSize, keySize int64
	var payloadTruncated, keyTruncated bool
	if err := pool.QueryRow(context.Background(), `SELECT message_key,raw_payload,payload_hash,original_payload_size,payload_truncated,key_hash,original_key_size,key_truncated
		FROM consumer_quarantine WHERE consumer_name='legacy-consumer' AND topic='orders' AND partition_id=0 AND offset_id=12`).
		Scan(&storedKey, &storedPayload, &storedPayloadHash, &payloadSize, &payloadTruncated, &storedKeyHash, &keySize, &keyTruncated); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(storedKey, legacyKey) || !bytes.Equal(storedPayload, legacyPayload) || !bytes.Equal(storedPayloadHash, legacyHash[:]) || payloadSize != int64(len(legacyPayload)) || payloadTruncated || keySize != int64(len(legacyKey)) || keyTruncated || storedKeyHash != nil {
		t.Fatal("migration did not preserve the legacy full record as non-truncated")
	}
	legacyDuplicate, err := postgres.NewQuarantine(pool, 3*time.Second).Store(context.Background(), "legacy-consumer", "orders", 0, 12, legacyKey, legacyPayload, "malformed_event", "redelivery")
	if err != nil || !legacyDuplicate {
		t.Fatalf("legacy full key was not safely recognized on redelivery: duplicate=%v err=%v", legacyDuplicate, err)
	}

	keyHash := sha256.Sum256([]byte("key"))
	invalidRows := []struct {
		name                 string
		key, payload         []byte
		payloadSize, keySize int64
		payloadTruncated     bool
		keyTruncated         bool
		reasonCode           string
	}{
		{name: "payload original smaller than stored", key: []byte("key"), payload: []byte("payload"), payloadSize: 6, keySize: 3},
		{name: "payload truncation flag mismatch", key: []byte("key"), payload: []byte("part"), payloadSize: 8, keySize: 3},
		{name: "key truncation flag mismatch", key: []byte("key"), payload: []byte("payload"), payloadSize: 7, keySize: 5, keyTruncated: false},
		{name: "truncated record without oversized reason", key: []byte("key"), payload: []byte("part"), payloadSize: 8, keySize: 3, payloadTruncated: true, reasonCode: "malformed_event"},
	}
	for index, test := range invalidRows {
		t.Run(test.name, func(t *testing.T) {
			payloadHash := sha256.Sum256(test.payload)
			reasonCode := test.reasonCode
			if reasonCode == "" {
				reasonCode = "malformed_event"
			}
			_, err := pool.Exec(context.Background(), `INSERT INTO consumer_quarantine(consumer_name,topic,partition_id,offset_id,message_key,raw_payload,payload_hash,original_payload_size,payload_truncated,key_hash,original_key_size,key_truncated,reason_code,reason_detail)
				VALUES('constraint-test','orders',0,$1,$2,$3,$4,$5,$6,$7,$8,$9,$10,'constraint test')`, index, test.key, test.payload, payloadHash[:], test.payloadSize, test.payloadTruncated, keyHash[:], test.keySize, test.keyTruncated, reasonCode)
			if err == nil {
				t.Fatal("inconsistent truncation metadata was accepted")
			}
		})
	}
}
