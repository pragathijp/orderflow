package config

import (
	"fmt"
	"net"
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

// MockAPIConfig contains only the local mock pricing API's operational settings.
type MockAPIConfig struct {
	HTTPAddress     string
	CatalogPath     string
	MaxRequestBytes int64
	ReadTimeout     time.Duration
	WriteTimeout    time.Duration
	IdleTimeout     time.Duration
	ShutdownTimeout time.Duration
}

// PricingAPIConfig contains the bounded HTTP settings used by pricing clients.
type PricingAPIConfig struct {
	BaseURL          string
	HTTPTimeout      time.Duration
	MaxResponseBytes int64
}

// PricingWorkerConfig contains bounded settings and identities for the pricing consumer.
// Its Kafka group and inbox consumer identity are service-specific and must not be
// shared with inventory or notification consumers.
type PricingWorkerConfig struct {
	ConsumerGroup        string
	InboxConsumer        string
	ScannerInterval      time.Duration
	Concurrency          int
	ClaimBatchSize       int
	DatabaseQueryTimeout time.Duration
	LeaseDuration        time.Duration
	LeaseRenewal         time.Duration
	MaximumDispatches    int
	RetryBaseDelay       time.Duration
	RetryMaximumDelay    time.Duration
	ShutdownGrace        time.Duration
}

type InventoryWorkerConfig struct {
	ConsumerGroup        string
	InboxConsumer        string
	ScannerInterval      time.Duration
	Concurrency          int
	ClaimBatchSize       int
	DatabaseQueryTimeout time.Duration
	LeaseDuration        time.Duration
	LeaseRenewal         time.Duration
	RetryBaseDelay       time.Duration
	RetryMaximumDelay    time.Duration
	ShutdownGrace        time.Duration
}

// RabbitMQConfig holds validated settings for the durable notification
// outbox relay and RabbitMQ publisher. URL may contain credentials and must
// never be logged.
type RabbitMQConfig struct {
	URL             string
	Exchange        string
	Queue           string
	BindingKey      string
	DLX             string
	DLQ             string
	DLQRoutingKey   string
	DialTimeout     time.Duration
	PublishTimeout  time.Duration
	RelayBatchSize  int
	RelayPoll       time.Duration
	ClaimLease      time.Duration
	RetryBaseDelay  time.Duration
	RetryMaxDelay   time.Duration
	DBQueryTimeout  time.Duration
	ShutdownTimeout time.Duration
}

func LoadRabbitMQ() (RabbitMQConfig, error) {
	return LoadRabbitMQFromLookup(os.LookupEnv)
}

func LoadRabbitMQFromLookup(lookup func(string) (string, bool)) (RabbitMQConfig, error) {
	cfg := RabbitMQConfig{
		URL:           lookupString(lookup, "ORDERFLOW_RABBITMQ_URL", "amqp://guest:guest@127.0.0.1:5672/"),
		Exchange:      lookupString(lookup, "ORDERFLOW_RABBITMQ_EXCHANGE", "orderflow.notifications"),
		Queue:         lookupString(lookup, "ORDERFLOW_RABBITMQ_QUEUE", "notification.email.v1"),
		BindingKey:    lookupString(lookup, "ORDERFLOW_RABBITMQ_BINDING_KEY", "notification.email.#"),
		DLX:           lookupString(lookup, "ORDERFLOW_RABBITMQ_DLX", "orderflow.notifications.dlx"),
		DLQ:           lookupString(lookup, "ORDERFLOW_RABBITMQ_DLQ", "notification.email.dlq"),
		DLQRoutingKey: lookupString(lookup, "ORDERFLOW_RABBITMQ_DLQ_ROUTING_KEY", "notification.email.dlq"),
	}
	parsed, err := url.Parse(cfg.URL)
	if err != nil || (parsed.Scheme != "amqp" && parsed.Scheme != "amqps") || parsed.Host == "" || parsed.Hostname() == "" || parsed.Opaque != "" || parsed.Fragment != "" {
		return RabbitMQConfig{}, fmt.Errorf("ORDERFLOW_RABBITMQ_URL must be a valid amqp:// or amqps:// URL")
	}
	if port := parsed.Port(); port != "" {
		if portNumber, portErr := strconv.Atoi(port); portErr != nil || portNumber < 1 || portNumber > 65535 {
			return RabbitMQConfig{}, fmt.Errorf("ORDERFLOW_RABBITMQ_URL must contain a valid port")
		}
	}
	if strings.TrimSpace(cfg.Exchange) == "" || strings.TrimSpace(cfg.Queue) == "" ||
		strings.TrimSpace(cfg.BindingKey) == "" || strings.TrimSpace(cfg.DLX) == "" ||
		strings.TrimSpace(cfg.DLQ) == "" || strings.TrimSpace(cfg.DLQRoutingKey) == "" {
		return RabbitMQConfig{}, fmt.Errorf("RabbitMQ exchange, queue, binding key, DLX, DLQ, and DLQ routing key must not be empty")
	}
	if cfg.DialTimeout, err = durationEnv(lookup, "ORDERFLOW_RABBITMQ_DIAL_TIMEOUT", 5*time.Second); err != nil || cfg.DialTimeout < 10*time.Millisecond || cfg.DialTimeout > 2*time.Minute {
		return RabbitMQConfig{}, fmt.Errorf("ORDERFLOW_RABBITMQ_DIAL_TIMEOUT must be from 10ms to 2m")
	}
	if cfg.PublishTimeout, err = durationEnv(lookup, "ORDERFLOW_RABBITMQ_PUBLISH_TIMEOUT", 5*time.Second); err != nil || cfg.PublishTimeout < 10*time.Millisecond || cfg.PublishTimeout > 2*time.Minute {
		return RabbitMQConfig{}, fmt.Errorf("ORDERFLOW_RABBITMQ_PUBLISH_TIMEOUT must be from 10ms to 2m")
	}
	if cfg.RelayBatchSize, err = intEnv(lookup, "ORDERFLOW_NOTIFICATION_RELAY_BATCH_SIZE", 50); err != nil || cfg.RelayBatchSize < 1 || cfg.RelayBatchSize > 1000 {
		return RabbitMQConfig{}, fmt.Errorf("ORDERFLOW_NOTIFICATION_RELAY_BATCH_SIZE must be from 1 to 1000")
	}
	if cfg.RelayPoll, err = durationEnv(lookup, "ORDERFLOW_NOTIFICATION_RELAY_POLL_INTERVAL", time.Second); err != nil || cfg.RelayPoll < 10*time.Millisecond || cfg.RelayPoll > time.Minute {
		return RabbitMQConfig{}, fmt.Errorf("ORDERFLOW_NOTIFICATION_RELAY_POLL_INTERVAL must be from 10ms to 1m")
	}
	if cfg.DBQueryTimeout, err = durationEnv(lookup, "ORDERFLOW_DB_QUERY_TIMEOUT", 3*time.Second); err != nil || cfg.DBQueryTimeout <= 0 || cfg.DBQueryTimeout > 2*time.Minute {
		return RabbitMQConfig{}, fmt.Errorf("ORDERFLOW_DB_QUERY_TIMEOUT must be positive and at most 2m")
	}
	if cfg.ClaimLease, err = durationEnv(lookup, "ORDERFLOW_NOTIFICATION_CLAIM_LEASE", 10*time.Minute); err != nil || cfg.ClaimLease <= 0 {
		return RabbitMQConfig{}, fmt.Errorf("ORDERFLOW_NOTIFICATION_CLAIM_LEASE must be positive")
	}
	maxDuration := time.Duration(1<<63 - 1)
	perMessage := cfg.PublishTimeout + cfg.DBQueryTimeout
	if perMessage < cfg.PublishTimeout || perMessage > (maxDuration-cfg.DBQueryTimeout)/time.Duration(cfg.RelayBatchSize) || cfg.ClaimLease < perMessage*time.Duration(cfg.RelayBatchSize)+cfg.DBQueryTimeout {
		return RabbitMQConfig{}, fmt.Errorf("ORDERFLOW_NOTIFICATION_CLAIM_LEASE must cover a serial publish and database acknowledgement for the full batch")
	}
	if cfg.RetryBaseDelay, err = durationEnv(lookup, "ORDERFLOW_NOTIFICATION_RETRY_BASE_DELAY", time.Second); err != nil || cfg.RetryBaseDelay <= 0 || cfg.RetryBaseDelay > time.Hour {
		return RabbitMQConfig{}, fmt.Errorf("ORDERFLOW_NOTIFICATION_RETRY_BASE_DELAY must be positive and at most 1h")
	}
	if cfg.RetryMaxDelay, err = durationEnv(lookup, "ORDERFLOW_NOTIFICATION_RETRY_MAX_DELAY", time.Minute); err != nil || cfg.RetryMaxDelay < cfg.RetryBaseDelay || cfg.RetryMaxDelay > 24*time.Hour {
		return RabbitMQConfig{}, fmt.Errorf("ORDERFLOW_NOTIFICATION_RETRY_MAX_DELAY must be at least base delay and at most 24h")
	}
	if cfg.ShutdownTimeout, err = durationEnv(lookup, "ORDERFLOW_NOTIFICATION_SHUTDOWN_TIMEOUT", 30*time.Second); err != nil || cfg.ShutdownTimeout <= 0 || cfg.ShutdownTimeout > 10*time.Minute {
		return RabbitMQConfig{}, fmt.Errorf("ORDERFLOW_NOTIFICATION_SHUTDOWN_TIMEOUT must be positive and at most 10m")
	}
	return cfg, nil
}

func LoadPricingWorker() (PricingWorkerConfig, error) {
	return LoadPricingWorkerFromLookup(os.LookupEnv)
}

func LoadPricingWorkerFromLookup(lookup func(string) (string, bool)) (PricingWorkerConfig, error) {
	cfg := PricingWorkerConfig{
		ConsumerGroup: lookupString(lookup, "ORDERFLOW_PRICING_WORKER_KAFKA_CONSUMER_GROUP", "orderflow-pricing-v1"),
		InboxConsumer: lookupString(lookup, "ORDERFLOW_PRICING_WORKER_INBOX_CONSUMER", "orderflow-pricing-v1"),
	}
	var err error
	if cfg.ScannerInterval, err = durationEnv(lookup, "ORDERFLOW_PRICING_WORKER_SCANNER_INTERVAL", time.Second); err != nil || cfg.ScannerInterval < 10*time.Millisecond || cfg.ScannerInterval > time.Minute {
		return PricingWorkerConfig{}, fmt.Errorf("ORDERFLOW_PRICING_WORKER_SCANNER_INTERVAL must be from 10ms to 1m")
	}
	if cfg.Concurrency, err = intEnv(lookup, "ORDERFLOW_PRICING_WORKER_CONCURRENCY", 4); err != nil || cfg.Concurrency < 1 || cfg.Concurrency > 128 {
		return PricingWorkerConfig{}, fmt.Errorf("ORDERFLOW_PRICING_WORKER_CONCURRENCY must be from 1 to 128")
	}
	cfg.ClaimBatchSize = cfg.Concurrency
	if cfg.DatabaseQueryTimeout, err = durationEnv(lookup, "ORDERFLOW_DB_QUERY_TIMEOUT", 3*time.Second); err != nil || cfg.DatabaseQueryTimeout <= 0 || cfg.DatabaseQueryTimeout > 2*time.Minute {
		return PricingWorkerConfig{}, fmt.Errorf("ORDERFLOW_DB_QUERY_TIMEOUT for the pricing worker must be positive and at most 2m")
	}
	if cfg.LeaseDuration, err = durationEnv(lookup, "ORDERFLOW_PRICING_WORKER_LEASE_DURATION", 30*time.Second); err != nil || cfg.LeaseDuration < time.Second || cfg.LeaseDuration > 10*time.Minute {
		return PricingWorkerConfig{}, fmt.Errorf("ORDERFLOW_PRICING_WORKER_LEASE_DURATION must be from 1s to 10m")
	}
	if cfg.LeaseRenewal, err = durationEnv(lookup, "ORDERFLOW_PRICING_WORKER_LEASE_RENEWAL", 5*time.Second); err != nil || cfg.LeaseRenewal <= 0 || cfg.LeaseRenewal >= cfg.LeaseDuration {
		return PricingWorkerConfig{}, fmt.Errorf("ORDERFLOW_PRICING_WORKER_LEASE_RENEWAL must be positive and shorter than the lease")
	}
	// Reserve at least half of the lease for a delayed renewal and its bounded
	// database round trip: one cadence plus one query timeout must fit in half.
	if cfg.LeaseRenewal > cfg.LeaseDuration/2 || cfg.DatabaseQueryTimeout > cfg.LeaseDuration/2-cfg.LeaseRenewal {
		return PricingWorkerConfig{}, fmt.Errorf("pricing worker lease must be at least twice the renewal interval plus database query timeout")
	}
	if cfg.MaximumDispatches, err = intEnv(lookup, "ORDERFLOW_PRICING_WORKER_MAX_DISPATCHES", 5); err != nil || cfg.MaximumDispatches < 1 || cfg.MaximumDispatches > 100 {
		return PricingWorkerConfig{}, fmt.Errorf("ORDERFLOW_PRICING_WORKER_MAX_DISPATCHES must be from 1 to 100")
	}
	if cfg.RetryBaseDelay, err = durationEnv(lookup, "ORDERFLOW_PRICING_WORKER_RETRY_BASE_DELAY", time.Second); err != nil || cfg.RetryBaseDelay <= 0 || cfg.RetryBaseDelay > time.Hour {
		return PricingWorkerConfig{}, fmt.Errorf("ORDERFLOW_PRICING_WORKER_RETRY_BASE_DELAY must be positive and at most 1h")
	}
	if cfg.RetryMaximumDelay, err = durationEnv(lookup, "ORDERFLOW_PRICING_WORKER_RETRY_MAX_DELAY", time.Minute); err != nil || cfg.RetryMaximumDelay < cfg.RetryBaseDelay || cfg.RetryMaximumDelay > 24*time.Hour {
		return PricingWorkerConfig{}, fmt.Errorf("ORDERFLOW_PRICING_WORKER_RETRY_MAX_DELAY must be at least the base delay and at most 24h")
	}
	if cfg.ShutdownGrace, err = durationEnv(lookup, "ORDERFLOW_PRICING_WORKER_SHUTDOWN_GRACE", 30*time.Second); err != nil || cfg.ShutdownGrace <= 0 || cfg.ShutdownGrace > 10*time.Minute {
		return PricingWorkerConfig{}, fmt.Errorf("ORDERFLOW_PRICING_WORKER_SHUTDOWN_GRACE must be positive and at most 10m")
	}
	if strings.TrimSpace(cfg.ConsumerGroup) == "" || strings.TrimSpace(cfg.InboxConsumer) == "" {
		return PricingWorkerConfig{}, fmt.Errorf("pricing worker Kafka group and inbox consumer identity must not be empty")
	}
	return cfg, nil
}

func LoadInventoryWorker() (InventoryWorkerConfig, error) {
	return LoadInventoryWorkerFromLookup(os.LookupEnv)
}

func LoadInventoryWorkerFromLookup(lookup func(string) (string, bool)) (InventoryWorkerConfig, error) {
	cfg := InventoryWorkerConfig{
		ConsumerGroup: lookupString(lookup, "ORDERFLOW_INVENTORY_WORKER_KAFKA_CONSUMER_GROUP", "orderflow-inventory-v1"),
		InboxConsumer: lookupString(lookup, "ORDERFLOW_INVENTORY_WORKER_INBOX_CONSUMER", "orderflow-inventory-v1"),
	}
	var err error
	if cfg.ScannerInterval, err = durationEnv(lookup, "ORDERFLOW_INVENTORY_WORKER_SCANNER_INTERVAL", time.Second); err != nil || cfg.ScannerInterval < 10*time.Millisecond || cfg.ScannerInterval > time.Minute {
		return InventoryWorkerConfig{}, fmt.Errorf("ORDERFLOW_INVENTORY_WORKER_SCANNER_INTERVAL must be from 10ms to 1m")
	}
	if cfg.Concurrency, err = intEnv(lookup, "ORDERFLOW_INVENTORY_WORKER_CONCURRENCY", 4); err != nil || cfg.Concurrency < 1 || cfg.Concurrency > 128 {
		return InventoryWorkerConfig{}, fmt.Errorf("ORDERFLOW_INVENTORY_WORKER_CONCURRENCY must be from 1 to 128")
	}
	cfg.ClaimBatchSize = cfg.Concurrency
	if cfg.DatabaseQueryTimeout, err = durationEnv(lookup, "ORDERFLOW_DB_QUERY_TIMEOUT", 3*time.Second); err != nil || cfg.DatabaseQueryTimeout <= 0 || cfg.DatabaseQueryTimeout > 2*time.Minute {
		return InventoryWorkerConfig{}, fmt.Errorf("ORDERFLOW_DB_QUERY_TIMEOUT for the inventory worker must be positive and at most 2m")
	}
	if cfg.LeaseDuration, err = durationEnv(lookup, "ORDERFLOW_INVENTORY_WORKER_LEASE_DURATION", 30*time.Second); err != nil || cfg.LeaseDuration < time.Second || cfg.LeaseDuration > 10*time.Minute {
		return InventoryWorkerConfig{}, fmt.Errorf("ORDERFLOW_INVENTORY_WORKER_LEASE_DURATION must be from 1s to 10m")
	}
	if cfg.LeaseRenewal, err = durationEnv(lookup, "ORDERFLOW_INVENTORY_WORKER_LEASE_RENEWAL", 5*time.Second); err != nil || cfg.LeaseRenewal <= 0 || cfg.LeaseRenewal >= cfg.LeaseDuration {
		return InventoryWorkerConfig{}, fmt.Errorf("ORDERFLOW_INVENTORY_WORKER_LEASE_RENEWAL must be positive and shorter than the lease")
	}
	if cfg.LeaseRenewal > cfg.LeaseDuration/2 || cfg.DatabaseQueryTimeout > cfg.LeaseDuration/2-cfg.LeaseRenewal {
		return InventoryWorkerConfig{}, fmt.Errorf("inventory worker lease must be at least twice the renewal interval plus database query timeout")
	}
	if cfg.RetryBaseDelay, err = durationEnv(lookup, "ORDERFLOW_INVENTORY_WORKER_RETRY_BASE_DELAY", time.Second); err != nil || cfg.RetryBaseDelay <= 0 || cfg.RetryBaseDelay > time.Hour {
		return InventoryWorkerConfig{}, fmt.Errorf("ORDERFLOW_INVENTORY_WORKER_RETRY_BASE_DELAY must be positive and at most 1h")
	}
	if cfg.RetryMaximumDelay, err = durationEnv(lookup, "ORDERFLOW_INVENTORY_WORKER_RETRY_MAX_DELAY", time.Minute); err != nil || cfg.RetryMaximumDelay < cfg.RetryBaseDelay || cfg.RetryMaximumDelay > 24*time.Hour {
		return InventoryWorkerConfig{}, fmt.Errorf("ORDERFLOW_INVENTORY_WORKER_RETRY_MAX_DELAY must be at least the base delay and at most 24h")
	}
	if cfg.ShutdownGrace, err = durationEnv(lookup, "ORDERFLOW_INVENTORY_WORKER_SHUTDOWN_GRACE", 30*time.Second); err != nil || cfg.ShutdownGrace <= 0 || cfg.ShutdownGrace > 10*time.Minute {
		return InventoryWorkerConfig{}, fmt.Errorf("ORDERFLOW_INVENTORY_WORKER_SHUTDOWN_GRACE must be positive and at most 10m")
	}
	if strings.TrimSpace(cfg.ConsumerGroup) == "" || strings.TrimSpace(cfg.InboxConsumer) == "" {
		return InventoryWorkerConfig{}, fmt.Errorf("inventory worker Kafka group and inbox consumer identity must not be empty")
	}
	return cfg, nil
}

func LoadPricingAPI() (PricingAPIConfig, error) {
	return LoadPricingAPIFromLookup(os.LookupEnv)
}

func LoadPricingAPIFromLookup(lookup func(string) (string, bool)) (PricingAPIConfig, error) {
	cfg := PricingAPIConfig{
		BaseURL: lookupString(lookup, "ORDERFLOW_PRICING_API_BASE_URL", "http://127.0.0.1:8081"),
	}
	parsed, err := url.Parse(cfg.BaseURL)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" || parsed.Hostname() == "" || parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" || parsed.Opaque != "" || (parsed.Path != "" && parsed.Path != "/") {
		return PricingAPIConfig{}, fmt.Errorf("ORDERFLOW_PRICING_API_BASE_URL must be an HTTP(S) origin without credentials, query, fragment, or path")
	}
	if port := parsed.Port(); port != "" {
		portNumber, portErr := strconv.Atoi(port)
		if portErr != nil || portNumber < 1 || portNumber > 65535 {
			return PricingAPIConfig{}, fmt.Errorf("ORDERFLOW_PRICING_API_BASE_URL must contain a valid port")
		}
	}
	cfg.HTTPTimeout, err = durationEnv(lookup, "ORDERFLOW_PRICING_API_HTTP_TIMEOUT", 5*time.Second)
	if err != nil || cfg.HTTPTimeout < 10*time.Millisecond || cfg.HTTPTimeout > 2*time.Minute {
		return PricingAPIConfig{}, fmt.Errorf("ORDERFLOW_PRICING_API_HTTP_TIMEOUT must be from 10ms to 2m")
	}
	cfg.MaxResponseBytes, err = int64Env(lookup, "ORDERFLOW_PRICING_API_MAX_RESPONSE_BYTES", 1<<20)
	if err != nil || cfg.MaxResponseBytes < 1<<10 || cfg.MaxResponseBytes > 8<<20 {
		return PricingAPIConfig{}, fmt.Errorf("ORDERFLOW_PRICING_API_MAX_RESPONSE_BYTES must be from 1024 to 8388608")
	}
	return cfg, nil
}

func LoadMockAPI() (MockAPIConfig, error) { return LoadMockAPIFromLookup(os.LookupEnv) }

func LoadMockAPIFromLookup(lookup func(string) (string, bool)) (MockAPIConfig, error) {
	var cfg MockAPIConfig
	cfg.HTTPAddress = lookupString(lookup, "ORDERFLOW_MOCK_API_ADDRESS", ":8081")
	if strings.TrimSpace(cfg.HTTPAddress) == "" {
		return MockAPIConfig{}, fmt.Errorf("ORDERFLOW_MOCK_API_ADDRESS must not be empty")
	}
	if _, port, err := net.SplitHostPort(cfg.HTTPAddress); err != nil {
		return MockAPIConfig{}, fmt.Errorf("ORDERFLOW_MOCK_API_ADDRESS must be host:port or :port")
	} else if portNumber, err := strconv.Atoi(port); err != nil || portNumber < 1 || portNumber > 65535 {
		return MockAPIConfig{}, fmt.Errorf("ORDERFLOW_MOCK_API_ADDRESS must contain a port from 1 to 65535")
	}
	cfg.CatalogPath = lookupString(lookup, "ORDERFLOW_PRICING_CATALOG_PATH", "config/pricing-catalog.example.json")
	if strings.TrimSpace(cfg.CatalogPath) == "" {
		return MockAPIConfig{}, fmt.Errorf("ORDERFLOW_PRICING_CATALOG_PATH must not be empty")
	}
	var err error
	cfg.MaxRequestBytes, err = int64Env(lookup, "ORDERFLOW_MOCK_API_MAX_REQUEST_BYTES", 1<<20)
	if err != nil || cfg.MaxRequestBytes < 1 || cfg.MaxRequestBytes > 8<<20 {
		return MockAPIConfig{}, fmt.Errorf("ORDERFLOW_MOCK_API_MAX_REQUEST_BYTES must be from 1 to 8388608")
	}
	for _, setting := range []struct {
		key      string
		fallback time.Duration
		target   *time.Duration
	}{
		{"ORDERFLOW_MOCK_API_READ_TIMEOUT", 5 * time.Second, &cfg.ReadTimeout},
		{"ORDERFLOW_MOCK_API_WRITE_TIMEOUT", 10 * time.Second, &cfg.WriteTimeout},
		{"ORDERFLOW_MOCK_API_IDLE_TIMEOUT", 60 * time.Second, &cfg.IdleTimeout},
		{"ORDERFLOW_MOCK_API_SHUTDOWN_TIMEOUT", 10 * time.Second, &cfg.ShutdownTimeout},
	} {
		*setting.target, err = durationEnv(lookup, setting.key, setting.fallback)
		if err != nil || *setting.target <= 0 {
			return MockAPIConfig{}, fmt.Errorf("%s must be a positive duration", setting.key)
		}
	}
	return cfg, nil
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

func int64Env(lookup func(string) (string, bool), key string, fallback int64) (int64, error) {
	value, ok := lookup(key)
	if !ok || value == "" {
		return fallback, nil
	}
	return strconv.ParseInt(value, 10, 64)
}

func durationEnv(lookup func(string) (string, bool), key string, fallback time.Duration) (time.Duration, error) {
	value, ok := lookup(key)
	if !ok || value == "" {
		return fallback, nil
	}
	return time.ParseDuration(value)
}
