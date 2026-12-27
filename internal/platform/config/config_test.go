package config

import (
	"testing"
	"time"
)

func TestLoadRequiresDatabaseURL(t *testing.T) {
	_, err := LoadFromLookup(func(string) (string, bool) { return "", false })
	if err == nil {
		t.Fatal("expected missing database URL to fail")
	}
}

func TestKafkaDefaultsAndLeaseValidation(t *testing.T) {
	cfg, err := LoadKafkaFromLookup(func(string) (string, bool) { return "", false })
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Topic != "order.lifecycle.v1" || cfg.RelayBatchSize != 50 || cfg.ConsumerPollRecords != 1 {
		t.Fatalf("unexpected Kafka defaults: %#v", cfg)
	}
	values := map[string]string{"ORDERFLOW_RELAY_BATCH_SIZE": "20", "ORDERFLOW_OUTBOX_CLAIM_LEASE": "3m", "ORDERFLOW_KAFKA_BROKERS": "localhost:9092, localhost:9093"}
	cfg, err = LoadKafkaFromLookup(func(key string) (string, bool) { v, ok := values[key]; return v, ok })
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.Brokers) != 2 || cfg.OutboxClaimLease.String() != "3m0s" {
		t.Fatalf("unexpected override: %#v", cfg)
	}
}

func TestKafkaRejectsShortLeaseAndInvalidBrokerList(t *testing.T) {
	for _, values := range []map[string]string{{"ORDERFLOW_RELAY_BATCH_SIZE": "10", "ORDERFLOW_KAFKA_PUBLISH_TIMEOUT": "5s", "ORDERFLOW_OUTBOX_CLAIM_LEASE": "20s"}, {"ORDERFLOW_KAFKA_BROKERS": "localhost:9092,"}} {
		if _, err := LoadKafkaFromLookup(func(key string) (string, bool) { v, ok := values[key]; return v, ok }); err == nil {
			t.Fatalf("expected invalid Kafka config: %#v", values)
		}
	}
}

func TestLoadDefaultsAndOverrides(t *testing.T) {
	values := map[string]string{
		"ORDERFLOW_DATABASE_URL":       "postgres://orderflow:secret@localhost:5432/orderflow?sslmode=disable",
		"ORDERFLOW_HTTP_ADDRESS":       "127.0.0.1:9090",
		"ORDERFLOW_DB_MAX_CONNECTIONS": "18",
		"ORDERFLOW_DB_CONNECT_TIMEOUT": "2s",
		"ORDERFLOW_DB_QUERY_TIMEOUT":   "1500ms",
	}
	cfg, err := LoadFromLookup(func(key string) (string, bool) {
		value, ok := values[key]
		return value, ok
	})
	if err != nil {
		t.Fatal(err)
	}
	if cfg.HTTPAddress != "127.0.0.1:9090" || cfg.DBMaxConnections != 18 || cfg.DBConnectTimeout.String() != "2s" || cfg.DBQueryTimeout.String() != "1.5s" {
		t.Fatalf("unexpected config: %#v", cfg)
	}
}

func TestLoadRejectsInvalidValues(t *testing.T) {
	base := map[string]string{"ORDERFLOW_DATABASE_URL": "postgres://localhost/orderflow"}
	for _, test := range []struct{ key, value string }{
		{"ORDERFLOW_DB_MAX_CONNECTIONS", "0"},
		{"ORDERFLOW_DB_MAX_CONNECTIONS", "many"},
		{"ORDERFLOW_DB_CONNECT_TIMEOUT", "soon"},
		{"ORDERFLOW_DB_QUERY_TIMEOUT", "0s"},
		{"ORDERFLOW_DATABASE_URL", "https://example.invalid/db"},
	} {
		t.Run(test.key+"="+test.value, func(t *testing.T) {
			values := map[string]string{}
			for k, v := range base {
				values[k] = v
			}
			values[test.key] = test.value
			if _, err := LoadFromLookup(func(key string) (string, bool) {
				value, ok := values[key]
				return value, ok
			}); err == nil {
				t.Fatal("expected invalid configuration to fail")
			}
		})
	}
}

func TestMockAPIDefaultsAndOverrides(t *testing.T) {
	cfg, err := LoadMockAPIFromLookup(func(string) (string, bool) { return "", false })
	if err != nil {
		t.Fatal(err)
	}
	if cfg.HTTPAddress != ":8081" || cfg.CatalogPath != "config/pricing-catalog.example.json" || cfg.MaxRequestBytes != 1<<20 || cfg.ShutdownTimeout.String() != "10s" {
		t.Fatalf("unexpected mock API defaults: %#v", cfg)
	}
	values := map[string]string{
		"ORDERFLOW_MOCK_API_ADDRESS": ":9091", "ORDERFLOW_PRICING_CATALOG_PATH": "./prices.json",
		"ORDERFLOW_MOCK_API_MAX_REQUEST_BYTES": "2048", "ORDERFLOW_MOCK_API_READ_TIMEOUT": "2s",
		"ORDERFLOW_MOCK_API_WRITE_TIMEOUT": "3s", "ORDERFLOW_MOCK_API_IDLE_TIMEOUT": "4s",
		"ORDERFLOW_MOCK_API_SHUTDOWN_TIMEOUT": "5s",
	}
	cfg, err = LoadMockAPIFromLookup(func(key string) (string, bool) { value, ok := values[key]; return value, ok })
	if err != nil {
		t.Fatal(err)
	}
	if cfg.HTTPAddress != ":9091" || cfg.CatalogPath != "./prices.json" || cfg.MaxRequestBytes != 2048 || cfg.ReadTimeout.String() != "2s" || cfg.ShutdownTimeout.String() != "5s" {
		t.Fatalf("unexpected mock API overrides: %#v", cfg)
	}
}

func TestMockAPIRejectsInvalidConfiguration(t *testing.T) {
	for _, values := range []map[string]string{
		{"ORDERFLOW_MOCK_API_ADDRESS": "localhost"},
		{"ORDERFLOW_MOCK_API_ADDRESS": ":70000"},
		{"ORDERFLOW_MOCK_API_MAX_REQUEST_BYTES": "0"},
		{"ORDERFLOW_MOCK_API_MAX_REQUEST_BYTES": "9000000"},
		{"ORDERFLOW_MOCK_API_READ_TIMEOUT": "0s"},
		{"ORDERFLOW_MOCK_API_WRITE_TIMEOUT": "invalid"},
		{"ORDERFLOW_MOCK_API_IDLE_TIMEOUT": "-1s"},
		{"ORDERFLOW_MOCK_API_SHUTDOWN_TIMEOUT": "0s"},
	} {
		if _, err := LoadMockAPIFromLookup(func(key string) (string, bool) { value, ok := values[key]; return value, ok }); err == nil {
			t.Fatalf("expected invalid mock API config to fail: %#v", values)
		}
	}
}

func TestPricingAPIDefaultsAndOverrides(t *testing.T) {
	cfg, err := LoadPricingAPIFromLookup(func(string) (string, bool) { return "", false })
	if err != nil {
		t.Fatal(err)
	}
	if cfg.BaseURL != "http://127.0.0.1:8081" || cfg.HTTPTimeout != 5*time.Second || cfg.MaxResponseBytes != 1<<20 {
		t.Fatalf("unexpected pricing API defaults: %#v", cfg)
	}
	values := map[string]string{
		"ORDERFLOW_PRICING_API_BASE_URL":           "https://pricing.internal:9443",
		"ORDERFLOW_PRICING_API_HTTP_TIMEOUT":       "12s",
		"ORDERFLOW_PRICING_API_MAX_RESPONSE_BYTES": "32768",
	}
	cfg, err = LoadPricingAPIFromLookup(func(key string) (string, bool) { value, ok := values[key]; return value, ok })
	if err != nil {
		t.Fatal(err)
	}
	if cfg.BaseURL != values["ORDERFLOW_PRICING_API_BASE_URL"] || cfg.HTTPTimeout != 12*time.Second || cfg.MaxResponseBytes != 32768 {
		t.Fatalf("unexpected pricing API overrides: %#v", cfg)
	}
}

func TestPricingAPIRejectsInvalidConfiguration(t *testing.T) {
	for _, values := range []map[string]string{
		{"ORDERFLOW_PRICING_API_BASE_URL": "ftp://pricing.local"},
		{"ORDERFLOW_PRICING_API_BASE_URL": "http:///v1/quotes"},
		{"ORDERFLOW_PRICING_API_BASE_URL": "http://:8081"},
		{"ORDERFLOW_PRICING_API_BASE_URL": "http://user:secret@pricing.local"},
		{"ORDERFLOW_PRICING_API_BASE_URL": "http://pricing.local/path"},
		{"ORDERFLOW_PRICING_API_BASE_URL": "http://pricing.local:65536"},
		{"ORDERFLOW_PRICING_API_BASE_URL": "http://pricing.local?token=x"},
		{"ORDERFLOW_PRICING_API_BASE_URL": "http://pricing.local#fragment"},
		{"ORDERFLOW_PRICING_API_HTTP_TIMEOUT": "0s"},
		{"ORDERFLOW_PRICING_API_HTTP_TIMEOUT": "1ns"},
		{"ORDERFLOW_PRICING_API_HTTP_TIMEOUT": "-1s"},
		{"ORDERFLOW_PRICING_API_HTTP_TIMEOUT": "3m"},
		{"ORDERFLOW_PRICING_API_HTTP_TIMEOUT": "soon"},
		{"ORDERFLOW_PRICING_API_MAX_RESPONSE_BYTES": "1023"},
		{"ORDERFLOW_PRICING_API_MAX_RESPONSE_BYTES": "8388609"},
		{"ORDERFLOW_PRICING_API_MAX_RESPONSE_BYTES": "large"},
	} {
		if _, err := LoadPricingAPIFromLookup(func(key string) (string, bool) { value, ok := values[key]; return value, ok }); err == nil {
			t.Fatalf("expected invalid pricing API config to fail: %#v", values)
		}
	}
}

func TestPricingWorkerDefaultsAndIndependentIdentity(t *testing.T) {
	cfg, err := LoadPricingWorkerFromLookup(func(string) (string, bool) { return "", false })
	if err != nil {
		t.Fatal(err)
	}
	if cfg.ConsumerGroup != "orderflow-pricing-v1" || cfg.InboxConsumer != "orderflow-pricing-v1" || cfg.Concurrency != 4 || cfg.ClaimBatchSize != cfg.Concurrency || cfg.DatabaseQueryTimeout != 3*time.Second || cfg.ShutdownGrace != 30*time.Second {
		t.Fatalf("unexpected pricing worker defaults: %#v", cfg)
	}
	values := map[string]string{
		"ORDERFLOW_PRICING_WORKER_KAFKA_CONSUMER_GROUP": "pricing-group-a",
		"ORDERFLOW_PRICING_WORKER_INBOX_CONSUMER":       "pricing-inbox-a",
		"ORDERFLOW_PRICING_WORKER_CONCURRENCY":          "8",
		"ORDERFLOW_PRICING_WORKER_LEASE_DURATION":       "45s",
		"ORDERFLOW_PRICING_WORKER_LEASE_RENEWAL":        "10s",
		"ORDERFLOW_PRICING_WORKER_MAX_DISPATCHES":       "3",
	}
	cfg, err = LoadPricingWorkerFromLookup(func(key string) (string, bool) { value, ok := values[key]; return value, ok })
	if err != nil {
		t.Fatal(err)
	}
	if cfg.ConsumerGroup != "pricing-group-a" || cfg.InboxConsumer != "pricing-inbox-a" || cfg.Concurrency != 8 || cfg.LeaseDuration != 45*time.Second || cfg.MaximumDispatches != 3 {
		t.Fatalf("unexpected pricing worker overrides: %#v", cfg)
	}
}

func TestPricingWorkerRejectsInvalidConfiguration(t *testing.T) {
	for _, values := range []map[string]string{
		{"ORDERFLOW_PRICING_WORKER_CONCURRENCY": "0"},
		{"ORDERFLOW_PRICING_WORKER_CONCURRENCY": "129"},
		{"ORDERFLOW_PRICING_WORKER_LEASE_DURATION": "500ms"},
		{"ORDERFLOW_PRICING_WORKER_LEASE_RENEWAL": "30s"},
		{"ORDERFLOW_PRICING_WORKER_MAX_DISPATCHES": "0"},
		{"ORDERFLOW_PRICING_WORKER_RETRY_MAX_DELAY": "500ms"},
		{"ORDERFLOW_PRICING_WORKER_LEASE_DURATION": "10s", "ORDERFLOW_PRICING_WORKER_LEASE_RENEWAL": "4s"},
		{"ORDERFLOW_DB_QUERY_TIMEOUT": "11s"},
		{"ORDERFLOW_PRICING_WORKER_SHUTDOWN_GRACE": "0s"},
		{"ORDERFLOW_PRICING_WORKER_SHUTDOWN_GRACE": "11m"},
	} {
		if _, err := LoadPricingWorkerFromLookup(func(key string) (string, bool) { value, ok := values[key]; return value, ok }); err == nil {
			t.Fatalf("expected invalid pricing worker config: %#v", values)
		}
	}
}

func TestRabbitMQDefaultsAndOverrides(t *testing.T) {
	cfg, err := LoadRabbitMQFromLookup(func(string) (string, bool) { return "", false })
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Exchange != "orderflow.notifications" || cfg.Queue != "notification.email.v1" ||
		cfg.BindingKey != "notification.email.#" || cfg.DLX != "orderflow.notifications.dlx" ||
		cfg.DLQ != "notification.email.dlq" || cfg.RelayBatchSize != 50 {
		t.Fatalf("unexpected RabbitMQ defaults: %#v", cfg)
	}
	values := map[string]string{
		"ORDERFLOW_RABBITMQ_URL":                     "amqps://user:pass@rmq.internal:5671/orderflow",
		"ORDERFLOW_RABBITMQ_EXCHANGE":                "custom.notifications",
		"ORDERFLOW_RABBITMQ_QUEUE":                   "custom.email.v1",
		"ORDERFLOW_RABBITMQ_BINDING_KEY":             "custom.email.#",
		"ORDERFLOW_NOTIFICATION_RELAY_BATCH_SIZE":    "10",
		"ORDERFLOW_RABBITMQ_PUBLISH_TIMEOUT":         "2s",
		"ORDERFLOW_DB_QUERY_TIMEOUT":                 "1s",
		"ORDERFLOW_NOTIFICATION_CLAIM_LEASE":         "1m",
		"ORDERFLOW_NOTIFICATION_RETRY_BASE_DELAY":    "2s",
		"ORDERFLOW_NOTIFICATION_RETRY_MAX_DELAY":     "30s",
		"ORDERFLOW_NOTIFICATION_RELAY_POLL_INTERVAL": "500ms",
	}
	cfg, err = LoadRabbitMQFromLookup(func(key string) (string, bool) { v, ok := values[key]; return v, ok })
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Exchange != "custom.notifications" || cfg.RelayBatchSize != 10 || cfg.ClaimLease != time.Minute || cfg.RetryMaxDelay != 30*time.Second {
		t.Fatalf("unexpected RabbitMQ overrides: %#v", cfg)
	}
}

func TestRabbitMQRejectsInvalidConfigurationWithoutLeakingURL(t *testing.T) {
	for _, values := range []map[string]string{
		{"ORDERFLOW_RABBITMQ_URL": "http://secret-user:super-secret@127.0.0.1:5672/"},
		{"ORDERFLOW_RABBITMQ_URL": "amqp://secret-user:super-secret@127.0.0.1:99999/"},
		{"ORDERFLOW_NOTIFICATION_RELAY_BATCH_SIZE": "10", "ORDERFLOW_RABBITMQ_PUBLISH_TIMEOUT": "5s", "ORDERFLOW_NOTIFICATION_CLAIM_LEASE": "20s"},
		{"ORDERFLOW_NOTIFICATION_RETRY_BASE_DELAY": "10s", "ORDERFLOW_NOTIFICATION_RETRY_MAX_DELAY": "5s"},
		{"ORDERFLOW_RABBITMQ_DIAL_TIMEOUT": "1ms"},
		{"ORDERFLOW_RABBITMQ_PUBLISH_TIMEOUT": "5m"},
		{"ORDERFLOW_NOTIFICATION_RELAY_BATCH_SIZE": "0"},
		{"ORDERFLOW_NOTIFICATION_SHUTDOWN_TIMEOUT": "0s"},
	} {
		if _, err := LoadRabbitMQFromLookup(func(key string) (string, bool) { v, ok := values[key]; return v, ok }); err == nil {
			t.Fatalf("expected invalid RabbitMQ config: %#v", values)
		} else if contains(err.Error(), "super-secret") {
			t.Fatalf("config error leaked secret credentials: %v", err)
		}
	}
}

func contains(haystack, needle string) bool {
	return len(needle) > 0 && len(haystack) >= len(needle) && func() bool {
		for i := 0; i <= len(haystack)-len(needle); i++ {
			if haystack[i:i+len(needle)] == needle {
				return true
			}
		}
		return false
	}()
}
