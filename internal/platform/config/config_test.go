package config

import "testing"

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
