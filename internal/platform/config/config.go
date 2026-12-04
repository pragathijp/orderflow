package config

import (
	"fmt"
	"net/url"
	"os"
	"strconv"
	"time"
)

type Config struct {
	DatabaseURL      string
	HTTPAddress      string
	DBMaxConnections int32
	DBConnectTimeout time.Duration
	DBQueryTimeout   time.Duration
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
