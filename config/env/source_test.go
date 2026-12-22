// [INPUT]: Environment variables and Source namespace/allowed-field options.
// [OUTPUT]: Verifies namespace prefixing, field whitelisting, and option validation.
// [POS]: Environment Source boundary tests. They use a deterministic environment callback.
// [PROTOCOL]: Update this header on change, then check AGENTS.md

package env

import (
	"context"
	"errors"
	"testing"
)

func TestSourceNamespaceAndAllowedFields(t *testing.T) {
	source, err := New(
		"APP_",
		WithNamespace("server"),
		WithAllowedFields("database_dsn", "gitlab"),
		WithEnviron(func() []string {
			return []string{
				"APP__DATABASE_DSN=postgres://localhost/db",
				"APP__GITLAB__URL=https://gitlab.example.com",
				"APP__REDIS_URL=redis://localhost:6379/0",
			}
		}),
	)
	if err != nil {
		t.Fatal(err)
	}
	snapshot, err := source.Load(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if value, ok := snapshot.Lookup("server", "database_dsn"); !ok || value != "postgres://localhost/db" {
		t.Fatalf("database_dsn = %#v, %v", value, ok)
	}
	if value, ok := snapshot.Lookup("server", "gitlab", "url"); !ok || value != "https://gitlab.example.com" {
		t.Fatalf("gitlab.url = %#v, %v", value, ok)
	}
	if _, ok := snapshot.Lookup("server", "redis_url"); ok {
		t.Fatal("redis_url was emitted despite the field allowlist")
	}
}

func TestSourceRejectsInvalidNamespaceAndAllowedField(t *testing.T) {
	if _, err := New("APP_", WithNamespace("")); !errors.Is(err, ErrInvalidOption) {
		t.Fatalf("empty namespace error = %v, want ErrInvalidOption", err)
	}
	if _, err := New("APP_", WithAllowedFields("")); !errors.Is(err, ErrInvalidOption) {
		t.Fatalf("empty allowed field error = %v, want ErrInvalidOption", err)
	}
}
