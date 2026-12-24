package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/pragathijp/orderflow/internal/platform/config"
	"github.com/pragathijp/orderflow/internal/platform/kafka"
	"github.com/pragathijp/orderflow/internal/platform/postgres"
	"github.com/pragathijp/orderflow/internal/pricingclient"
	"github.com/pragathijp/orderflow/internal/pricingworker"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if err := run(logger); err != nil {
		logger.Error("pricing worker stopped", "error", err)
		os.Exit(1)
	}
}

func run(logger *slog.Logger) error {
	appConfig, err := config.Load()
	if err != nil {
		return fmt.Errorf("invalid application configuration: %w", err)
	}
	kafkaConfig, err := config.LoadKafka()
	if err != nil {
		return fmt.Errorf("invalid Kafka configuration: %w", err)
	}
	pricingAPIConfig, err := config.LoadPricingAPI()
	if err != nil {
		return fmt.Errorf("invalid pricing API configuration: %w", err)
	}
	workerConfig, err := config.LoadPricingWorker()
	if err != nil {
		return fmt.Errorf("invalid pricing worker configuration: %w", err)
	}

	rootCtx, stopSignals := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stopSignals()

	connectCtx, cancelConnect := context.WithTimeout(rootCtx, appConfig.DBConnectTimeout)
	pool, err := postgres.NewPool(connectCtx, appConfig.DatabaseURL, postgres.PoolOptions{
		MaxConnections: appConfig.DBMaxConnections,
		ConnectTimeout: appConfig.DBConnectTimeout,
	})
	cancelConnect()
	if err != nil {
		return fmt.Errorf("connect to PostgreSQL: %w", err)
	}

	var kafkaResource closeResource
	defer func() { closeResources(kafkaResource, pool) }()

	inbox := postgres.NewInbox(pool, workerConfig.DatabaseQueryTimeout)
	quarantine := postgres.NewQuarantine(pool, workerConfig.DatabaseQueryTimeout)
	attempts := postgres.NewPricingAttempts(pool, workerConfig.DatabaseQueryTimeout)
	pricingAPI, err := pricingclient.New(pricingAPIConfig.BaseURL, pricingAPIConfig.HTTPTimeout, pricingAPIConfig.MaxResponseBytes)
	if err != nil {
		return fmt.Errorf("create pricing API client: %w", err)
	}
	worker, err := pricingworker.New(inbox, attempts, pricingAPI, workerConfig)
	if err != nil {
		return fmt.Errorf("create pricing worker: %w", err)
	}
	consumer, err := kafka.NewConsumer(kafkaConfig.Brokers, kafkaConfig.Topic, workerConfig.ConsumerGroup, kafkaConfig.ConsumerPollRecords)
	if err != nil {
		return fmt.Errorf("create Kafka consumer: %w", err)
	}
	kafkaResource = consumer

	logger.Info("pricing worker started",
		"topic", kafkaConfig.Topic,
		"consumer_group", workerConfig.ConsumerGroup,
		"inbox_consumer", workerConfig.InboxConsumer,
		"concurrency", workerConfig.Concurrency,
	)
	err = superviseComponents(rootCtx,
		func(ctx context.Context) error { return consumer.Run(ctx, worker, quarantine) },
		worker.Run,
	)
	if err != nil {
		return fmt.Errorf("pricing worker service failed: %w", err)
	}
	logger.Info("pricing worker stopped")
	return nil
}

type componentRunner func(context.Context) error

type componentResult struct {
	name string
	err  error
}

// superviseComponents runs Kafka intake and inbox recovery independently. If
// either stops before the root context is cancelled, it cancels and joins the
// sibling before returning.
func superviseComponents(rootCtx context.Context, kafkaRun, workerRun componentRunner) error {
	if rootCtx == nil || kafkaRun == nil || workerRun == nil {
		return errors.New("pricing worker component runners are required")
	}
	runCtx, cancel := context.WithCancel(rootCtx)
	defer cancel()
	results := make(chan componentResult, 2)
	go func() { results <- componentResult{name: "Kafka intake", err: kafkaRun(runCtx)} }()
	go func() { results <- componentResult{name: "inbox recovery", err: workerRun(runCtx)} }()

	var componentErrors []error
	for range 2 {
		result := <-results
		componentErr := result.err
		if runCtx.Err() != nil {
			componentErr = withoutShutdownCancellation(componentErr)
		}
		if componentErr == nil {
			if runCtx.Err() != nil {
				continue
			}
			componentErrors = append(componentErrors, fmt.Errorf("%s stopped unexpectedly", result.name))
			cancel()
			continue
		}
		componentErrors = append(componentErrors, fmt.Errorf("%s stopped: %w", result.name, componentErr))
		cancel()
	}
	return errors.Join(componentErrors...)
}

// withoutShutdownCancellation removes cancellation-only causes while retaining
// independent errors joined with context.Canceled during service shutdown.
func withoutShutdownCancellation(err error) error {
	if err == nil {
		return nil
	}
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		causes := joined.Unwrap()
		retained := make([]error, 0, len(causes))
		for _, cause := range causes {
			if cause = withoutShutdownCancellation(cause); cause != nil {
				retained = append(retained, cause)
			}
		}
		return errors.Join(retained...)
	}
	if errors.Is(err, context.Canceled) {
		if wrapped, ok := err.(interface{ Unwrap() error }); ok {
			return withoutShutdownCancellation(wrapped.Unwrap())
		}
		return nil
	}
	return err
}

type closeResource interface {
	Close()
}

func closeResources(kafkaResource, postgresResource closeResource) {
	if kafkaResource != nil {
		kafkaResource.Close()
	}
	if postgresResource != nil {
		postgresResource.Close()
	}
}
