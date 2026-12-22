// [INPUT]: Environment variables and Source namespace/allowed-field/load-only options.
// [OUTPUT]: Verifies namespace prefixing, field whitelisting, load-only startup, and option validation.
// [POS]: Environment Source boundary tests. They use a deterministic environment callback.
// [PROTOCOL]: Update this header on change, then check AGENTS.md

package env

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/keelab/keelith/config"
)

func TestLoadOnlySource(t *testing.T) {
	source, err := New(
		"APP_",
		WithLoadOnly(),
		WithEnviron(func() []string { return []string{"APP_NAME=keelith"} }),
	)
	if err != nil {
		t.Fatal(err)
	}
	if !source.LoadOnly() {
		t.Fatal("LoadOnly() = false, want true")
	}
	if _, err := source.Watch(context.Background()); !errors.Is(err, config.ErrLoadOnlySource) {
		t.Fatalf("Watch() error = %v, want ErrLoadOnlySource", err)
	}

	manager, err := config.New(config.WithSources(source))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := manager.Watch(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Manager.Watch() error = %v, want context deadline", err)
	}
	if _, ok := manager.Current(); !ok {
		t.Fatal("Manager.Current() is unavailable after load-only startup")
	}
}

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
