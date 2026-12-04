package config

import (
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	DatabaseURL      string
	HTTPAddress      string
	DBMaxConnections int32
	DBConnectTimeout time.Duration
	DBQueryTimeout   time.Duration
}

type KafkaConfig struct {
	Brokers             []string
	Topic               string
	ConsumerGroup       string
	RelayBatchSize      int
	RelayPollInterval   time.Duration
	PublishTimeout      time.Duration
	DBQueryTimeout      time.Duration
	OutboxClaimLease    time.Duration
	ConsumerPollRecords int
}

func LoadKafka() (KafkaConfig, error) { return LoadKafkaFromLookup(os.LookupEnv) }

func LoadKafkaFromLookup(lookup func(string) (string, bool)) (KafkaConfig, error) {
	var cfg KafkaConfig
	brokers := lookupString(lookup, "ORDERFLOW_KAFKA_BROKERS", "127.0.0.1:9092")
	for _, broker := range strings.Split(brokers, ",") {
		broker = strings.TrimSpace(broker)
		if broker == "" {
			return KafkaConfig{}, fmt.Errorf("ORDERFLOW_KAFKA_BROKERS contains an empty address")
		}
		cfg.Brokers = append(cfg.Brokers, broker)
	}
	cfg.Topic = lookupString(lookup, "ORDERFLOW_KAFKA_TOPIC", "order.lifecycle.v1")
	cfg.ConsumerGroup = lookupString(lookup, "ORDERFLOW_KAFKA_CONSUMER_GROUP", "orderflow-inbox-v1")
	if strings.TrimSpace(cfg.Topic) == "" || strings.TrimSpace(cfg.ConsumerGroup) == "" {
		return KafkaConfig{}, fmt.Errorf("Kafka topic and consumer group must not be empty")
	}
	var err error
	cfg.RelayBatchSize, err = intEnv(lookup, "ORDERFLOW_RELAY_BATCH_SIZE", 50)
	if err != nil || cfg.RelayBatchSize < 1 || cfg.RelayBatchSize > 1000 {
		return KafkaConfig{}, fmt.Errorf("ORDERFLOW_RELAY_BATCH_SIZE must be from 1 to 1000")
	}
	cfg.RelayPollInterval, err = durationEnv(lookup, "ORDERFLOW_RELAY_POLL_INTERVAL", time.Second)
	if err != nil || cfg.RelayPollInterval <= 0 {
		return KafkaConfig{}, fmt.Errorf("ORDERFLOW_RELAY_POLL_INTERVAL must be positive")
	}
	cfg.PublishTimeout, err = durationEnv(lookup, "ORDERFLOW_KAFKA_PUBLISH_TIMEOUT", 5*time.Second)
	if err != nil || cfg.PublishTimeout <= 0 {
		return KafkaConfig{}, fmt.Errorf("ORDERFLOW_KAFKA_PUBLISH_TIMEOUT must be positive")
	}
	cfg.DBQueryTimeout, err = durationEnv(lookup, "ORDERFLOW_DB_QUERY_TIMEOUT", 3*time.Second)
	if err != nil || cfg.DBQueryTimeout <= 0 {
		return KafkaConfig{}, fmt.Errorf("ORDERFLOW_DB_QUERY_TIMEOUT must be positive")
	}
	cfg.OutboxClaimLease, err = durationEnv(lookup, "ORDERFLOW_OUTBOX_CLAIM_LEASE", 10*time.Minute)
	maxDuration := time.Duration(1<<63 - 1)
	perEvent := cfg.PublishTimeout + cfg.DBQueryTimeout
	if perEvent < cfg.PublishTimeout || perEvent > (maxDuration-cfg.DBQueryTimeout)/time.Duration(cfg.RelayBatchSize) || err != nil || cfg.OutboxClaimLease < perEvent*time.Duration(cfg.RelayBatchSize)+cfg.DBQueryTimeout {
		return KafkaConfig{}, fmt.Errorf("ORDERFLOW_OUTBOX_CLAIM_LEASE must cover a serial publish and database acknowledgement for the full batch")
	}
	cfg.ConsumerPollRecords, err = intEnv(lookup, "ORDERFLOW_KAFKA_CONSUMER_POLL_RECORDS", 1)
	if err != nil || cfg.ConsumerPollRecords != 1 {
		return KafkaConfig{}, fmt.Errorf("ORDERFLOW_KAFKA_CONSUMER_POLL_RECORDS must be 1 until ordered batch commits are implemented")
	}
	return cfg, nil
}

func lookupString(lookup func(string) (string, bool), key, fallback string) string {
	value, ok := lookup(key)
	if !ok || strings.TrimSpace(value) == "" {
		return fallback
	}
	return strings.TrimSpace(value)
}

func Load() (Config, error) {
	return LoadFromLookup(os.LookupEnv)
}

func LoadFromLookup(lookup func(string) (string, bool)) (Config, error) {
	var cfg Config
	cfg.DatabaseURL, _ = lookup("ORDERFLOW_DATABASE_URL")
	if cfg.DatabaseURL == "" {
		return Config{}, fmt.Errorf("ORDERFLOW_DATABASE_URL is required")
	}
	dbURL, err := url.Parse(cfg.DatabaseURL)
	if err != nil || (dbURL.Scheme != "postgres" && dbURL.Scheme != "postgresql") || dbURL.Host == "" {
		return Config{}, fmt.Errorf("ORDERFLOW_DATABASE_URL must be a valid PostgreSQL URL")
	}

	cfg.HTTPAddress, _ = lookup("ORDERFLOW_HTTP_ADDRESS")
	if cfg.HTTPAddress == "" {
		cfg.HTTPAddress = ":8080"
	}

	maxConns, err := intEnv(lookup, "ORDERFLOW_DB_MAX_CONNECTIONS", 10)
	if err != nil || maxConns < 1 || maxConns > 1000 {
		return Config{}, fmt.Errorf("ORDERFLOW_DB_MAX_CONNECTIONS must be an integer from 1 to 1000")
	}
	cfg.DBMaxConnections = int32(maxConns)

	cfg.DBConnectTimeout, err = durationEnv(lookup, "ORDERFLOW_DB_CONNECT_TIMEOUT", 5*time.Second)
	if err != nil || cfg.DBConnectTimeout <= 0 {
		return Config{}, fmt.Errorf("ORDERFLOW_DB_CONNECT_TIMEOUT must be a positive duration")
	}
	cfg.DBQueryTimeout, err = durationEnv(lookup, "ORDERFLOW_DB_QUERY_TIMEOUT", 3*time.Second)
	if err != nil || cfg.DBQueryTimeout <= 0 {
		return Config{}, fmt.Errorf("ORDERFLOW_DB_QUERY_TIMEOUT must be a positive duration")
	}
	return cfg, nil
}

func intEnv(lookup func(string) (string, bool), key string, fallback int) (int, error) {
	value, ok := lookup(key)
	if !ok || value == "" {
		return fallback, nil
	}
	return strconv.Atoi(value)
}

func durationEnv(lookup func(string) (string, bool), key string, fallback time.Duration) (time.Duration, error) {
	value, ok := lookup(key)
	if !ok || value == "" {
		return fallback, nil
	}
	return time.ParseDuration(value)
}
