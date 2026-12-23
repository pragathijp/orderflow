package postgres_test

import (
	"fmt"
	"net/url"
	"strings"
	"testing"
)

const (
	testDatabaseHost = "127.0.0.1"
	testDatabasePort = "5434"
	testDatabaseName = "orderflow_test"
)

func validateTestDatabaseURL(databaseURL string) error {
	parsed, err := url.Parse(databaseURL)
	if err != nil || (parsed.Scheme != "postgres" && parsed.Scheme != "postgresql") || parsed.Opaque != "" || parsed.Fragment != "" {
		return fmt.Errorf("ORDERFLOW_TEST_DATABASE_URL must be a valid PostgreSQL URL")
	}
	host := strings.ToLower(parsed.Hostname())
	if host != testDatabaseHost || parsed.Port() != testDatabasePort {
		return fmt.Errorf("ORDERFLOW_TEST_DATABASE_URL must point to %s:%s, got %q:%q", testDatabaseHost, testDatabasePort, host, parsed.Port())
	}
	if parsed.EscapedPath() != "/"+testDatabaseName {
		return fmt.Errorf("ORDERFLOW_TEST_DATABASE_URL must target the dedicated %s database", testDatabaseName)
	}
	return nil
}

func TestValidateTestDatabaseURL(t *testing.T) {
	tests := []struct {
		name    string
		url     string
		wantErr bool
	}{
		{"accepted postgres URL", "postgres://orderflow:secret@127.0.0.1:5434/orderflow_test?sslmode=disable", false},
		{"accepted postgresql URL", "postgresql://orderflow:secret@127.0.0.1:5434/orderflow_test", false},
		{"wrong host", "postgres://orderflow:secret@localhost:5434/orderflow_test", true},
		{"wrong remote host", "postgres://orderflow:secret@192.168.1.10:5434/orderflow_test", true},
		{"wrong port", "postgres://orderflow:secret@127.0.0.1:5433/orderflow_test", true},
		{"wrong database", "postgres://orderflow:secret@127.0.0.1:5434/postgres", true},
		{"nested database path", "postgres://orderflow:secret@127.0.0.1:5434/orderflow_test/other", true},
		{"wrong scheme", "http://orderflow:secret@127.0.0.1:5434/orderflow_test", true},
		{"malformed URL", "not a URL", true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := validateTestDatabaseURL(test.url)
			if (err != nil) != test.wantErr {
				t.Fatalf("validateTestDatabaseURL() error = %v, wantErr %v", err, test.wantErr)
			}
		})
	}
}
