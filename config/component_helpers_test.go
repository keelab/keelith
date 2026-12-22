package config_test

import (
	"context"
	"errors"
	"testing"

	"github.com/keelab/keelith/config"
	"github.com/keelab/keelith/config/testsource"
)

type helperSettings struct {
	Address string `json:"address"`
}

func helperSnapshot(t *testing.T, revision string, values map[string]any) config.Snapshot {
	t.Helper()
	snapshot, err := config.NewSnapshot(revision, values)
	if err != nil {
		t.Fatalf("NewSnapshot() error = %v", err)
	}
	return snapshot
}

func TestNewComponentManagerDoesNotLoad(t *testing.T) {
	t.Parallel()

	component, manager, err := config.NewComponentManager[helperSettings](
		"server",
		"server",
		[]config.Source{testsource.New(helperSnapshot(t, "initial", map[string]any{
			"server": map[string]any{"address": "127.0.0.1"},
		}))},
	)
	if err != nil {
		t.Fatalf("NewComponentManager() error = %v", err)
	}
	if component == nil || manager == nil {
		t.Fatal("NewComponentManager() returned nil component or manager")
	}
	if _, ok := component.Current(); ok {
		t.Fatal("component has a value before the initial load")
	}
}

func TestLoadComponentLoadsAndBinds(t *testing.T) {
	t.Parallel()

	loaded, err := config.LoadComponent[helperSettings](
		context.Background(),
		"server",
		"server",
		[]config.Source{testsource.New(helperSnapshot(t, "initial", map[string]any{
			"server": map[string]any{"address": "127.0.0.1"},
		}))},
	)
	if err != nil {
		t.Fatalf("LoadComponent() error = %v", err)
	}
	if loaded.Value.Address != "127.0.0.1" {
		t.Fatalf("loaded address = %q", loaded.Value.Address)
	}
	if loaded.Component == nil || loaded.Manager == nil {
		t.Fatal("LoadComponent() returned nil component or manager")
	}
	if _, ok := loaded.Manager.Current(); !ok {
		t.Fatal("manager has no current snapshot after LoadComponent")
	}
}

func TestLoadComponentReturnsLoadError(t *testing.T) {
	t.Parallel()

	_, err := config.LoadComponent[helperSettings](
		context.Background(),
		"server",
		"server",
		[]config.Source{testsource.New(helperSnapshot(t, "empty", map[string]any{}))},
	)
	if err == nil {
		t.Fatal("LoadComponent() error = nil")
	}
	if !errors.Is(err, config.ErrTypedDecode) {
		t.Fatalf("LoadComponent() error = %v, want ErrTypedDecode", err)
	}
}
