package postgres_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pragathijp/orderflow/internal/domain"
	"github.com/pragathijp/orderflow/internal/orderapi"
	"github.com/pragathijp/orderflow/internal/platform/postgres"
)

func TestPostgresConcurrentIdempotencyAndOutbox(t *testing.T) {
	pool, store := testPostgresStore(t)
	handler := orderapi.NewHandler(store)
	const count = 16
	responses := make(chan domain.AcceptedOrder, count)
	errorsCh := make(chan error, count)
	var wait sync.WaitGroup
	for i := 0; i < count; i++ {
		wait.Add(1)
		go func() {
			defer wait.Done()
			recorder := integrationPost(handler, "integration-same-key", `{"currency":"USD","items":[{"sku":"SKU-1","quantity":2}]}`)
			if recorder.Code != http.StatusAccepted {
				errorsCh <- fmt.Errorf("POST status = %d: %s", recorder.Code, recorder.Body.String())
				return
			}
			var response domain.AcceptedOrder
			if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil {
				errorsCh <- err
				return
			}
			responses <- response
		}()
	}
	wait.Wait()
	close(responses)
	close(errorsCh)
	for err := range errorsCh {
		t.Fatal(err)
	}
	var accepted domain.AcceptedOrder
	for response := range responses {
		if accepted.OrderID == "" {
			accepted = response
			continue
		}
		if response != accepted {
			t.Fatalf("responses differ: %#v and %#v", response, accepted)
		}
	}

	var orderCount, itemCount, idemCount, outboxCount int
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM orders`).Scan(&orderCount); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM order_items`).Scan(&itemCount); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM api_idempotency WHERE idempotency_key = $1`, "integration-same-key").Scan(&idemCount); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM outbox_events WHERE aggregate_id = $1`, accepted.OrderID).Scan(&outboxCount); err != nil {
		t.Fatal(err)
	}
	if orderCount != 1 || itemCount != 1 || idemCount != 1 || outboxCount != 1 {
		t.Fatalf("row counts: orders=%d items=%d idempotency=%d outbox=%d; want 1 each", orderCount, itemCount, idemCount, outboxCount)
	}
	var eventType string
	var schemaVersion int
	var aggregateVersion int64
	var eventOrderID string
	if err := pool.QueryRow(context.Background(), `
		SELECT event_type, schema_version, (payload->'aggregate'->>'version')::bigint, payload->'data'->>'order_id'
		FROM outbox_events WHERE aggregate_id = $1`, accepted.OrderID).Scan(&eventType, &schemaVersion, &aggregateVersion, &eventOrderID); err != nil {
		t.Fatal(err)
	}
	if eventType != "order.created" || schemaVersion != 1 || aggregateVersion != 1 || eventOrderID != accepted.OrderID {
		t.Fatalf("unexpected outbox event type=%q schema=%d aggregate_version=%d order_id=%q", eventType, schemaVersion, aggregateVersion, eventOrderID)
	}

	conflict := integrationPost(handler, "integration-same-key", `{"currency":"USD","items":[{"sku":"SKU-1","quantity":5}]}`)
	if conflict.Code != http.StatusConflict {
		t.Fatalf("different payload status=%d, want 409", conflict.Code)
	}

	status := httptest.NewRecorder()
	handler.ServeHTTP(status, httptest.NewRequest(http.MethodGet, "/v1/orders/"+accepted.OrderID, nil))
	if status.Code != http.StatusOK {
		t.Fatalf("GET status=%d, want 200; body=%s", status.Code, status.Body.String())
	}
}

func TestPostgresRollsBackWhenOutboxInsertFails(t *testing.T) {
	pool, store := testPostgresStore(t)
	ctx := context.Background()
	_, err := pool.Exec(ctx, `CREATE FUNCTION reject_test_outbox() RETURNS trigger AS $$ BEGIN RAISE EXCEPTION 'forced outbox failure'; END; $$ LANGUAGE plpgsql`)
	if err != nil {
		t.Fatal(err)
	}
	_, err = pool.Exec(ctx, `CREATE TRIGGER reject_test_outbox BEFORE INSERT ON outbox_events FOR EACH ROW EXECUTE FUNCTION reject_test_outbox()`)
	if err != nil {
		t.Fatal(err)
	}

	recorder := integrationPost(orderapi.NewHandler(store), "rollback-key", `{"currency":"USD","items":[{"sku":"SKU-ROLLBACK","quantity":1}]}`)
	if recorder.Code != http.StatusServiceUnavailable {
		t.Fatalf("POST status=%d, want 503; body=%s", recorder.Code, recorder.Body.String())
	}
	for table, query := range map[string]string{
		"orders":          `SELECT count(*) FROM orders`,
		"order_items":     `SELECT count(*) FROM order_items`,
		"api_idempotency": `SELECT count(*) FROM api_idempotency WHERE idempotency_key = 'rollback-key'`,
		"outbox_events":   `SELECT count(*) FROM outbox_events`,
	} {
		var count int
		if err := pool.QueryRow(ctx, query).Scan(&count); err != nil {
			t.Fatal(err)
		}
		if count != 0 {
			t.Errorf("%s has %d rows after failed transaction, want 0", table, count)
		}
	}
}

func testPostgresStore(t *testing.T) (*pgxpool.Pool, *postgres.Store) {
	t.Helper()
	databaseURL := os.Getenv("ORDERFLOW_TEST_DATABASE_URL")
	if databaseURL == "" {
		t.Skip("set ORDERFLOW_TEST_DATABASE_URL to the dedicated local 127.0.0.1:5433/orderflow_test database to run PostgreSQL integration tests")
	}
	parsedURL, err := url.Parse(databaseURL)
	if err != nil {
		t.Fatal("ORDERFLOW_TEST_DATABASE_URL must be a valid PostgreSQL URL")
	}
	host := strings.ToLower(parsedURL.Hostname())
	if host != "127.0.0.1" || parsedURL.Port() != "5433" {
		t.Fatalf("ORDERFLOW_TEST_DATABASE_URL must point to 127.0.0.1:5433, got %q:%q", host, parsedURL.Port())
	}
	databaseName := strings.ToLower(strings.TrimPrefix(parsedURL.Path, "/"))
	if databaseName != "orderflow_test" {
		t.Fatalf("ORDERFLOW_TEST_DATABASE_URL must target the dedicated orderflow_test database, got %q", databaseName)
	}

	adminConfig, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		t.Fatal("ORDERFLOW_TEST_DATABASE_URL contains invalid PostgreSQL connection settings")
	}
	adminPool, err := pgxpool.NewWithConfig(context.Background(), adminConfig)
	if err != nil {
		t.Fatal("could not create PostgreSQL test pool")
	}
	if err := adminPool.Ping(context.Background()); err != nil {
		adminPool.Close()
		t.Fatal("could not connect to the dedicated PostgreSQL test database")
	}
	id, err := domain.NewID()
	if err != nil {
		adminPool.Close()
		t.Fatal(err)
	}
	schema := "orderflow_test_" + strings.ReplaceAll(id, "-", "")
	if _, err := adminPool.Exec(context.Background(), `CREATE SCHEMA "`+schema+`"`); err != nil {
		adminPool.Close()
		t.Fatalf("create isolated test schema: %v", err)
	}

	schemaConfig, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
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

	migrationPaths, err := filepath.Glob(filepath.Join("..", "..", "..", "db", "migrations", "*.sql"))
	if err != nil {
		t.Fatal(err)
	}
	for _, migrationPath := range migrationPaths {
		migration, err := os.ReadFile(migrationPath)
		if err != nil {
			t.Fatalf("read migration %s: %v", migrationPath, err)
		}
		sqlText := string(migration)
		upMarker, downMarker := "-- +goose Up", "-- +goose Down"
		upIndex, downIndex := strings.Index(sqlText, upMarker), strings.Index(sqlText, downMarker)
		if upIndex < 0 || downIndex <= upIndex {
			t.Fatalf("migration %s is missing Goose Up/Down markers", migrationPath)
		}
		upSQL := strings.TrimSpace(sqlText[upIndex+len(upMarker) : downIndex])
		if _, err := pool.Exec(context.Background(), upSQL); err != nil {
			t.Fatalf("apply migration %s in isolated test schema: %v", migrationPath, err)
		}
	}

	t.Cleanup(func() {
		pool.Close()
		_, _ = adminPool.Exec(context.Background(), `DROP SCHEMA "`+schema+`" CASCADE`)
		adminPool.Close()
	})
	return pool, postgres.NewStore(pool, 3*time.Second)
}

func integrationPost(handler http.Handler, key, body string) *httptest.ResponseRecorder {
	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodPost, "/v1/orders", strings.NewReader(body))
	request.Header.Set("Idempotency-Key", key)
	handler.ServeHTTP(recorder, request)
	return recorder
}
