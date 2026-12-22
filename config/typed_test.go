// [INPUT]: Typed Component options, configuration snapshots and test sources.
// [OUTPUT]: Verifies field defaults, required fields and normalization callbacks.
// [POS]: Typed Component boundary tests. They do not start external services.
// [PROTOCOL]: Update this header on change, then check AGENTS.md

package config_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/keelab/keelith/config"
	"github.com/keelab/keelith/config/testsource"
)

type typedSettings struct {
	Host    string        `config:"host" required:"true"`
	Port    int           `config:"port" default:"8080"`
	Timeout time.Duration `config:"timeout" default:"5s"`
}

func TestComponentFieldDefaultsAndNormalizer(t *testing.T) {
	initial := snapshot(t, "initial", map[string]any{
		"app": map[string]any{"host": "  example.com  "},
	})
	source := testsource.New(initial)
	component, err := config.NewComponent[typedSettings](
		"app",
		"app",
		config.WithComponentNormalizer(func(value typedSettings) (typedSettings, error) {
			value.Host = strings.TrimSpace(value.Host)
			return value, nil
		}),
	)
	if err != nil {
		t.Fatal(err)
	}
	manager, err := config.New(config.WithSources(source), config.WithBindings(component))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := manager.Load(context.Background()); err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	value, ok := component.Current()
	if !ok {
		t.Fatal("Component.Current() is unavailable")
	}
	if value.Host != "example.com" || value.Port != 8080 || value.Timeout != 5*time.Second {
		t.Fatalf("Current() = %#v, want normalized and defaulted value", value)
	}
}

func TestComponentRequiredFieldMissing(t *testing.T) {
	initial := snapshot(t, "missing", map[string]any{
		"app": map[string]any{"port": "8080"},
	})
	component, err := config.NewComponent[typedSettings]("app", "app")
	if err != nil {
		t.Fatal(err)
	}
	manager, err := config.New(
		config.WithSources(testsource.New(initial)),
		config.WithBindings(component),
	)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := manager.Load(context.Background()); !errors.Is(err, config.ErrRequiredField) {
		t.Fatalf("Load() error = %v, want ErrRequiredField", err)
	}
}

func TestComponentRequiredFieldRejectsExplicitEmptyValue(t *testing.T) {
	initial := snapshot(t, "empty", map[string]any{
		"app": map[string]any{"host": "  "},
	})
	component, err := config.NewComponent[typedSettings]("app", "app")
	if err != nil {
		t.Fatal(err)
	}
	manager, err := config.New(
		config.WithSources(testsource.New(initial)),
		config.WithBindings(component),
	)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := manager.Load(context.Background()); !errors.Is(err, config.ErrRequiredField) {
		t.Fatalf("Load() error = %v, want ErrRequiredField", err)
	}
}

func TestComponentNormalizerError(t *testing.T) {
	initial := snapshot(t, "normalize-error", map[string]any{
		"app": map[string]any{"host": "example.com"},
	})
	component, err := config.NewComponent[typedSettings](
		"app",
		"app",
		config.WithComponentNormalizer(func(typedSettings) (typedSettings, error) {
			return typedSettings{}, errors.New("normalization failed")
		}),
	)
	if err != nil {
		t.Fatal(err)
	}
	manager, err := config.New(
		config.WithSources(testsource.New(initial)),
		config.WithBindings(component),
	)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := manager.Load(context.Background()); !errors.Is(err, config.ErrNormalization) {
		t.Fatalf("Load() error = %v, want ErrNormalization", err)
	}
}

func snapshot(t *testing.T, revision string, values map[string]any) config.Snapshot {
	t.Helper()
	value, err := config.NewSnapshot(revision, values)
	if err != nil {
		t.Fatal(err)
	}
	return value
}
