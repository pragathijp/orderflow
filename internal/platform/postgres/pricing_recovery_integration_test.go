package postgres_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pragathijp/orderflow/internal/domain"
)

const (
	legacyPayloadLimit     = 1 << 20
	quarantinePayloadLimit = 2 << 20
)

func TestPostgresPricingWorkerRecoveryMigration(t *testing.T) {
	pool := testPostgresPoolBeforePricingRecovery(t)
	ctx := context.Background()
	orderID := "3d598f9f-4f7c-42bd-8e69-25302e21f430"
	if _, err := pool.Exec(ctx, `INSERT INTO orders(id,state,currency,aggregate_version,created_at,updated_at) VALUES($1,'PENDING','INR',1,now(),now())`, orderID); err != nil {
		t.Fatal(err)
	}
	oldPayload := []byte("legacy quarantine row")
	oldHash := sha256.Sum256(oldPayload)
	if _, err := pool.Exec(ctx, `INSERT INTO consumer_quarantine(consumer_name,topic,partition_id,offset_id,raw_payload,payload_hash,reason_code,reason_detail) VALUES('legacy-consumer','orders',0,1,$1,$2,'malformed','legacy row')`, oldPayload, oldHash[:]); err != nil {
		t.Fatal(err)
	}
	legacyAttemptID := "57afcf98-7c9e-4b09-b1d0-0f5b587344ae"
	if _, err := pool.Exec(ctx, `INSERT INTO pricing_attempts(id,order_id,source_message_id,request_hash,idempotency_key,request_attempt_count,status) VALUES($1,$2,$3,$4,$5,7,'PENDING')`, legacyAttemptID, orderID, "c03e2a50-4853-4bb0-8a0e-03ae84f96b57", make([]byte, 32), "legacy-pricing-key"); err != nil {
		t.Fatal(err)
	}
	legacySucceededID := "51fa1700-774f-41a8-a22a-e26507f4198a"
	legacyFailedID := "b094da63-12a0-4a4c-bb5f-3c7848106407"
	if _, err := pool.Exec(ctx, `INSERT INTO pricing_attempts(id,order_id,source_message_id,request_hash,idempotency_key,status) VALUES($1,$2,$3,$4,$5,'SUCCEEDED'),($6,$2,$7,$4,$8,'FAILED')`, legacySucceededID, orderID, "cd663431-d3f8-44fc-b8ba-d035e604d0e4", make([]byte, 32), "legacy-success-key", legacyFailedID, "a9d81287-5865-4077-8011-6b516f8231ae", "legacy-failure-key"); err != nil {
		t.Fatal(err)
	}

	applyMigration(t, pool, "000005_pricing_worker_recovery.sql")

	var attemptCount int
	var status string
	var inFlight bool
	if err := pool.QueryRow(ctx, `SELECT request_attempt_count,status,dispatch_in_flight FROM pricing_attempts WHERE id=$1`, legacyAttemptID).Scan(&attemptCount, &status, &inFlight); err != nil {
		t.Fatal(err)
	}
	if attemptCount != 7 || status != "PENDING" || inFlight {
		t.Fatalf("legacy attempt changed: count=%d status=%s in_flight=%v", attemptCount, status, inFlight)
	}
	var storedPayload []byte
	var storedHash []byte
	var originalSize int64
	if err := pool.QueryRow(ctx, `SELECT raw_payload,payload_hash,original_payload_size FROM consumer_quarantine WHERE consumer_name='legacy-consumer'`).Scan(&storedPayload, &storedHash, &originalSize); err != nil {
		t.Fatal(err)
	}
	if string(storedPayload) != string(oldPayload) || string(storedHash) != string(oldHash[:]) || originalSize != int64(len(oldPayload)) {
		t.Fatal("legacy quarantine row was not preserved by migration")
	}
	for _, id := range []string{legacySucceededID, legacyFailedID} {
		if _, err := pool.Exec(ctx, `UPDATE pricing_attempts SET updated_at=now() WHERE id=$1`, id); err != nil {
			t.Fatalf("legacy terminal attempt %s is no longer valid: %v", id, err)
		}
	}

	newAttempt := func(t *testing.T, status string, response any, failure *string, dispatchInFlight bool) error {
		t.Helper()
		id, err := domain.NewID()
		if err != nil {
			t.Fatal(err)
		}
		sourceID, err := domain.NewID()
		if err != nil {
			t.Fatal(err)
		}
		var responseJSON []byte
		if response != nil {
			responseJSON, err = jsonMarshal(response)
			if err != nil {
				t.Fatal(err)
			}
		}
		_, err = pool.Exec(ctx, `INSERT INTO pricing_attempts(id,order_id,source_message_id,request_hash,idempotency_key,status,response_payload,terminal_failure_code,dispatch_in_flight) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9)`, id, orderID, sourceID, make([]byte, 32), "key-"+id, status, responseJSON, failure, dispatchInFlight)
		return err
	}

	if err := newAttempt(t, "PENDING", nil, nil, false); err != nil {
		t.Fatalf("PENDING without outcome rejected: %v", err)
	}
	if err := newAttempt(t, "PENDING", nil, nil, true); err != nil {
		t.Fatalf("in-flight PENDING rejected: %v", err)
	}
	if err := newAttempt(t, "RESPONSE_READY", map[string]any{"quote_id": "quote-test"}, nil, false); err != nil {
		t.Fatalf("valid RESPONSE_READY rejected: %v", err)
	}
	failureCode := "pricing_retry_exhausted"
	if err := newAttempt(t, "FAILURE_READY", nil, &failureCode, false); err != nil {
		t.Fatalf("valid FAILURE_READY rejected: %v", err)
	}
	if err := newAttempt(t, "SUCCEEDED", map[string]any{"quote_id": "quote-complete"}, nil, false); err != nil {
		t.Fatalf("SUCCEEDED response snapshot rejected: %v", err)
	}
	if err := newAttempt(t, "FAILED", nil, &failureCode, false); err != nil {
		t.Fatalf("FAILED failure code rejected: %v", err)
	}
	if err := newAttempt(t, "SUCCEEDED", nil, nil, false); err != nil {
		t.Fatalf("legacy SUCCEEDED row without snapshot rejected: %v", err)
	}
	if err := newAttempt(t, "FAILED", nil, nil, false); err != nil {
		t.Fatalf("legacy FAILED row without code rejected: %v", err)
	}

	invalid := []struct {
		name     string
		status   string
		response any
		failure  *string
		inFlight bool
	}{
		{"response ready without response", "RESPONSE_READY", nil, nil, false},
		{"response ready with failure", "RESPONSE_READY", map[string]any{"quote_id": "q"}, &failureCode, false},
		{"failure ready without code", "FAILURE_READY", nil, nil, false},
		{"failure ready with response", "FAILURE_READY", map[string]any{"quote_id": "q"}, &failureCode, false},
		{"pending with response", "PENDING", map[string]any{"quote_id": "q"}, nil, false},
		{"succeeded with failure", "SUCCEEDED", nil, &failureCode, false},
		{"failed with response", "FAILED", map[string]any{"quote_id": "q"}, nil, false},
		{"in-flight response ready", "RESPONSE_READY", map[string]any{"quote_id": "q"}, nil, true},
		{"blank failure code", "FAILURE_READY", nil, stringPointer(" "), false},
	}
	for _, test := range invalid {
		t.Run(test.name, func(t *testing.T) {
			if err := newAttempt(t, test.status, test.response, test.failure, test.inFlight); err == nil {
				t.Fatal("invalid attempt state was accepted")
			}
		})
	}
	if err := newAttempt(t, "UNKNOWN", nil, nil, false); err == nil {
		t.Fatal("unsupported attempt status was accepted")
	}

	largePayload := bytes.Repeat([]byte{0x7f}, legacyPayloadLimit+17)
	largeHash := sha256.Sum256(largePayload)
	if _, err := pool.Exec(ctx, `INSERT INTO consumer_quarantine(consumer_name,topic,partition_id,offset_id,raw_payload,payload_hash,original_payload_size,reason_code,reason_detail) VALUES('pricing-worker','orders',1,10,$1,$2,$3,'malformed_json','oversized malformed payload')`, largePayload, largeHash[:], len(largePayload)); err != nil {
		t.Fatalf("store full payload larger than 1 MiB: %v", err)
	}
	var roundTrip []byte
	var roundTripHash []byte
	var roundTripSize int64
	if err := pool.QueryRow(ctx, `SELECT raw_payload,payload_hash,original_payload_size FROM consumer_quarantine WHERE consumer_name='pricing-worker' AND offset_id=10`).Scan(&roundTrip, &roundTripHash, &roundTripSize); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(roundTrip, largePayload) || !bytes.Equal(roundTripHash, largeHash[:]) || roundTripSize != int64(len(largePayload)) {
		t.Fatal("large quarantined payload was truncated or its hash/size was not preserved")
	}

	boundaryPayload := bytes.Repeat([]byte{0x01}, quarantinePayloadLimit)
	boundaryHash := sha256.Sum256(boundaryPayload)
	if _, err := pool.Exec(ctx, `INSERT INTO consumer_quarantine(consumer_name,topic,partition_id,offset_id,raw_payload,payload_hash,original_payload_size,reason_code,reason_detail) VALUES('pricing-worker','orders',1,11,$1,$2,$3,'malformed_json','maximum bounded payload')`, boundaryPayload, boundaryHash[:], len(boundaryPayload)); err != nil {
		t.Fatalf("store maximum 2 MiB payload: %v", err)
	}
	overLimit := bytes.Repeat([]byte{0x02}, quarantinePayloadLimit+1)
	overLimitHash := sha256.Sum256(overLimit)
	if _, err := pool.Exec(ctx, `INSERT INTO consumer_quarantine(consumer_name,topic,partition_id,offset_id,raw_payload,payload_hash,original_payload_size,reason_code,reason_detail) VALUES('pricing-worker','orders',1,12,$1,$2,$3,'malformed_json','over-bound payload')`, overLimit, overLimitHash[:], len(overLimit)); err == nil {
		t.Fatal("payload above 2 MiB was accepted")
	} else {
		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) || pgErr.Code != "23514" {
			t.Fatalf("over-bound payload failed for unexpected reason: %v", err)
		}
	}
}

func testPostgresPoolBeforePricingRecovery(t *testing.T) *pgxpool.Pool {
	t.Helper()
	databaseURL := os.Getenv("ORDERFLOW_TEST_DATABASE_URL")
	if databaseURL == "" {
		t.Skip("set ORDERFLOW_TEST_DATABASE_URL to the dedicated local 127.0.0.1:5434/orderflow_test database to run PostgreSQL migration tests")
	}
	if err := validateTestDatabaseURL(databaseURL); err != nil {
		t.Fatal(err)
	}
	config, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	adminPool, err := pgxpool.NewWithConfig(context.Background(), config)
	if err != nil {
		t.Fatal(err)
	}
	if err := adminPool.Ping(context.Background()); err != nil {
		adminPool.Close()
		t.Fatalf("connect to dedicated test database: %v", err)
	}
	id, err := domain.NewID()
	if err != nil {
		adminPool.Close()
		t.Fatal(err)
	}
	schema := "orderflow_recovery_" + strings.ReplaceAll(id, "-", "")
	if _, err := adminPool.Exec(context.Background(), `CREATE SCHEMA "`+schema+`"`); err != nil {
		adminPool.Close()
		t.Fatalf("create isolated schema: %v", err)
	}
	schemaConfig, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		_, _ = adminPool.Exec(context.Background(), `DROP SCHEMA "`+schema+`" CASCADE`)
		adminPool.Close()
		t.Fatal(err)
	}
	schemaConfig.ConnConfig.RuntimeParams["search_path"] = schema
	pool, err := pgxpool.NewWithConfig(context.Background(), schemaConfig)
	if err != nil {
		_, _ = adminPool.Exec(context.Background(), `DROP SCHEMA "`+schema+`" CASCADE`)
		adminPool.Close()
		t.Fatalf("create isolated schema pool: %v", err)
	}
	if err := pool.Ping(context.Background()); err != nil {
		pool.Close()
		_, _ = adminPool.Exec(context.Background(), `DROP SCHEMA "`+schema+`" CASCADE`)
		adminPool.Close()
		t.Fatalf("connect to isolated schema: %v", err)
	}
	t.Cleanup(func() {
		pool.Close()
		_, _ = adminPool.Exec(context.Background(), `DROP SCHEMA "`+schema+`" CASCADE`)
		adminPool.Close()
	})
	migrationPaths, err := filepath.Glob(filepath.Join("..", "..", "..", "db", "migrations", "*.sql"))
	if err != nil {
		t.Fatal(err)
	}
	for _, migrationPath := range migrationPaths {
		if filepath.Base(migrationPath) >= "000005_pricing_worker_recovery.sql" {
			break
		}
		applyMigrationFile(t, pool, migrationPath)
	}
	return pool
}

func applyMigration(t *testing.T, pool *pgxpool.Pool, name string) {
	t.Helper()
	path := filepath.Join("..", "..", "..", "db", "migrations", name)
	applyMigrationFile(t, pool, path)
}

func applyMigrationFile(t *testing.T, pool *pgxpool.Pool, path string) {
	t.Helper()
	contents, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read migration %s: %v", path, err)
	}
	sql := string(contents)
	upMarker, downMarker := "-- +goose Up", "-- +goose Down"
	up, down := strings.Index(sql, upMarker), strings.Index(sql, downMarker)
	if up < 0 || down <= up {
		t.Fatalf("migration %s is missing Goose Up/Down markers", path)
	}
	if _, err := pool.Exec(context.Background(), strings.TrimSpace(sql[up+len(upMarker):down])); err != nil {
		t.Fatalf("apply migration %s: %v", path, err)
	}
}

func jsonMarshal(value any) ([]byte, error) { return json.Marshal(value) }

func stringPointer(value string) *string { return &value }
