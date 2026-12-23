package postgres

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const MaxQuarantinePayloadBytes = 2 << 20

var (
	ErrQuarantineConflict = errors.New("Kafka coordinates already contain different quarantined bytes")
)

type Quarantine struct {
	pool         *pgxpool.Pool
	queryTimeout time.Duration
}

func NewQuarantine(pool *pgxpool.Pool, queryTimeout time.Duration) *Quarantine {
	return &Quarantine{pool: pool, queryTimeout: queryTimeout}
}

// Store persists complete hashes and bounded prefixes before the caller commits
// the offset. Truncated rows explicitly represent only a prefix, not a complete
// copy. An exact duplicate at the same coordinates is idempotent.
func (q *Quarantine) Store(ctx context.Context, consumer, topic string, partition int32, offset int64, key, payload []byte, reasonCode, reasonDetail string) (bool, error) {
	if strings.TrimSpace(consumer) == "" || strings.TrimSpace(topic) == "" || partition < 0 || offset < 0 || strings.TrimSpace(reasonCode) == "" {
		return false, errors.New("quarantine consumer, topic, coordinates, and reason code are required")
	}
	payloadHash := sha256.Sum256(payload)
	keyHash := sha256.Sum256(key)
	payloadPrefix := boundedQuarantinePrefix(payload)
	keyPrefix := boundedQuarantinePrefix(key)
	payloadTruncated := len(payload) > len(payloadPrefix)
	keyTruncated := len(key) > len(keyPrefix)
	if payloadTruncated || keyTruncated {
		reasonCode = "oversized_record"
	}
	if len(reasonCode) > 100 {
		return false, errors.New("quarantine reason code exceeds 100 bytes")
	}
	if len(reasonDetail) > 1000 {
		reasonDetail = reasonDetail[:1000]
	}
	ctx, cancel := boundedContext(ctx, q.queryTimeout)
	defer cancel()
	tx, err := q.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return false, fmt.Errorf("begin Kafka quarantine transaction: %w", err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	tag, err := tx.Exec(ctx, `INSERT INTO consumer_quarantine(consumer_name,topic,partition_id,offset_id,message_key,raw_payload,payload_hash,original_payload_size,payload_truncated,key_hash,original_key_size,key_truncated,reason_code,reason_detail)
		VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14) ON CONFLICT(consumer_name,topic,partition_id,offset_id) DO NOTHING`,
		consumer, topic, partition, offset, keyPrefix, payloadPrefix, payloadHash[:], len(payload), payloadTruncated, keyHash[:], len(key), keyTruncated, reasonCode, reasonDetail)
	if err != nil {
		return false, fmt.Errorf("insert quarantined Kafka record: %w", err)
	}
	duplicate := tag.RowsAffected() == 0
	if duplicate {
		var storedKey, storedPayload, storedPayloadHash, storedKeyHash []byte
		var originalPayloadSize, originalKeySize int64
		var storedPayloadTruncated, storedKeyTruncated bool
		var storedReasonCode string
		err := tx.QueryRow(ctx, `SELECT message_key,raw_payload,payload_hash,original_payload_size,payload_truncated,key_hash,original_key_size,key_truncated,reason_code
			FROM consumer_quarantine WHERE consumer_name=$1 AND topic=$2 AND partition_id=$3 AND offset_id=$4 FOR UPDATE`, consumer, topic, partition, offset).
			Scan(&storedKey, &storedPayload, &storedPayloadHash, &originalPayloadSize, &storedPayloadTruncated, &storedKeyHash, &originalKeySize, &storedKeyTruncated, &storedReasonCode)
		if err != nil {
			return false, fmt.Errorf("read duplicate quarantined Kafka record: %w", err)
		}
		// Legacy rows predate key_hash. Their keys are non-truncated and fully
		// stored, so deriving the same digest from the complete stored key is safe.
		if len(storedKeyHash) == 0 && !storedKeyTruncated {
			legacyHash := sha256.Sum256(storedKey)
			storedKeyHash = legacyHash[:]
		}
		if !bytes.Equal(storedPayloadHash, payloadHash[:]) || originalPayloadSize != int64(len(payload)) || !bytes.Equal(storedPayload, payloadPrefix) || storedPayloadTruncated != payloadTruncated ||
			!bytes.Equal(storedKeyHash, keyHash[:]) || originalKeySize != int64(len(key)) || !bytes.Equal(storedKey, keyPrefix) || storedKeyTruncated != keyTruncated || storedReasonCode != reasonCode {
			return false, ErrQuarantineConflict
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("commit quarantined Kafka record: %w", err)
	}
	return duplicate, nil
}

func boundedQuarantinePrefix(value []byte) []byte {
	if len(value) <= MaxQuarantinePayloadBytes {
		return value
	}
	return value[:MaxQuarantinePayloadBytes]
}
