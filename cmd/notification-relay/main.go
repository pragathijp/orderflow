package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/pragathijp/orderflow/internal/notificationrelay"
	"github.com/pragathijp/orderflow/internal/platform/config"
	"github.com/pragathijp/orderflow/internal/platform/postgres"
	"github.com/pragathijp/orderflow/internal/platform/rabbitmq"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if err := run(logger); err != nil {
		logger.Error("notification relay stopped", "error", err)
		os.Exit(1)
	}
}

func run(logger *slog.Logger) error {
	app, err := config.Load()
	if err != nil {
		return fmt.Errorf("invalid application configuration: %w", err)
	}
	rmqCfg, err := config.LoadRabbitMQ()
	if err != nil {
		return fmt.Errorf("invalid RabbitMQ configuration: %w", err)
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	pool, err := postgres.NewPool(ctx, app.DatabaseURL, postgres.PoolOptions{
		MaxConnections: app.DBMaxConnections,
		ConnectTimeout: app.DBConnectTimeout,
	})
	if err != nil {
		return fmt.Errorf("connect PostgreSQL: %w", err)
	}
	defer pool.Close()

	publisher, err := rabbitmq.NewConfirmPublisher(rabbitmq.Options{
		URL: rmqCfg.URL,
		Topology: rabbitmq.Topology{
			Exchange:      rmqCfg.Exchange,
			Queue:         rmqCfg.Queue,
			BindingKey:    rmqCfg.BindingKey,
			DLX:           rmqCfg.DLX,
			DLQ:           rmqCfg.DLQ,
			DLQRoutingKey: rmqCfg.DLQRoutingKey,
		},
		DialTimeout:    rmqCfg.DialTimeout,
		PublishTimeout: rmqCfg.PublishTimeout,
		Logger:         logger,
	})
	if err != nil {
		return fmt.Errorf("create RabbitMQ publisher: %w", err)
	}
	defer func() {
		if err := publisher.Close(); err != nil {
			logger.Warn("close RabbitMQ publisher failed", "error", err)
		}
	}()

	store := postgres.NewStore(pool, app.DBQueryTimeout)
	relay, err := notificationrelay.New(store, publisher, notificationrelay.Config{
		Exchange:       rmqCfg.Exchange,
		BatchSize:      rmqCfg.RelayBatchSize,
		Lease:          rmqCfg.ClaimLease,
		PublishTimeout: rmqCfg.PublishTimeout,
		RetryBaseDelay: rmqCfg.RetryBaseDelay,
		RetryMaxDelay:  rmqCfg.RetryMaxDelay,
	}, logger)
	if err != nil {
		return fmt.Errorf("create notification relay: %w", err)
	}

	logger.Info("notification relay started",
		"exchange", rmqCfg.Exchange,
		"queue", rmqCfg.Queue,
		"batch_size", rmqCfg.RelayBatchSize,
	)
	return relay.Run(ctx, rmqCfg.RelayPoll)
}
