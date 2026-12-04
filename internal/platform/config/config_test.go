package config

import "testing"

func TestLoadRequiresDatabaseURL(t *testing.T) {
	_, err := LoadFromLookup(func(string) (string, bool) { return "", false })
	if err == nil {
		t.Fatal("expected missing database URL to fail")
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
