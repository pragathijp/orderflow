package main

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/pragathijp/orderflow/internal/orderapi"
	"github.com/pragathijp/orderflow/internal/platform/config"
	"github.com/pragathijp/orderflow/internal/platform/postgres"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	cfg, err := config.Load()
	if err != nil {
		logger.Error("invalid configuration", "error", err)
		os.Exit(1)
	}

	connectCtx, cancel := context.WithTimeout(context.Background(), cfg.DBConnectTimeout)
	pool, err := postgres.NewPool(connectCtx, cfg.DatabaseURL, postgres.PoolOptions{
		MaxConnections: cfg.DBMaxConnections,
		ConnectTimeout: cfg.DBConnectTimeout,
	})
	cancel()
	if err != nil {
		logger.Error("PostgreSQL is unavailable")
		os.Exit(1)
	}
	defer pool.Close()

	api := orderapi.NewHandler(postgres.NewStore(pool, cfg.DBQueryTimeout))
	server := &http.Server{
		Addr:              cfg.HTTPAddress,
		Handler:           api,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    16 << 10,
	}
	logger.Info("order-api listening", "address", cfg.HTTPAddress)
	if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		logger.Error("order-api stopped", "error", err)
		os.Exit(1)
	}
}
