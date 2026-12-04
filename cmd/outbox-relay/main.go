package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/pragathijp/orderflow/internal/outbox"
	"github.com/pragathijp/orderflow/internal/platform/config"
	"github.com/pragathijp/orderflow/internal/platform/kafka"
	"github.com/pragathijp/orderflow/internal/platform/postgres"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if err := run(logger); err != nil {
		logger.Error("outbox relay stopped", "error", err)
		os.Exit(1)
	}
}

func run(logger *slog.Logger) error {
	app, err := config.Load()
	if err != nil {
		return fmt.Errorf("invalid application configuration: %w", err)
	}
	kafkaConfig, err := config.LoadKafka()
	if err != nil {
		return fmt.Errorf("invalid Kafka configuration: %w", err)
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	pool, err := postgres.NewPool(ctx, app.DatabaseURL, postgres.PoolOptions{MaxConnections: app.DBMaxConnections, ConnectTimeout: app.DBConnectTimeout})
	if err != nil {
		return fmt.Errorf("connect PostgreSQL: %w", err)
	}
	defer pool.Close()
	producer, err := kafka.NewProducer(kafkaConfig.Brokers, kafkaConfig.PublishTimeout)
	if err != nil {
		return fmt.Errorf("create Kafka producer: %w", err)
	}
	defer producer.Close()
	store := postgres.NewStore(pool, app.DBQueryTimeout)
	relay := outbox.New(store, producer, kafkaConfig.Topic, kafkaConfig.RelayBatchSize, kafkaConfig.OutboxClaimLease, kafkaConfig.PublishTimeout, logger)
	logger.Info("outbox relay started", "topic", kafkaConfig.Topic, "batch_size", kafkaConfig.RelayBatchSize)
	return relay.Run(ctx, kafkaConfig.RelayPollInterval)
}
