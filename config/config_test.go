// [INPUT]: Test sources, configuration snapshots and Binding callbacks.
// [OUTPUT]: Verifies Manager keeps the active snapshot when a Binding apply fails.
// [POS]: Configuration manager boundary tests. They do not start external services.
// [PROTOCOL]: Update this header on change, then check AGENTS.md

package config_test

import (
	"context"
	"errors"
	"testing"

	"github.com/keelab/keelith/config"
	"github.com/keelab/keelith/config/testsource"
)

type failingBinding struct {
	applyCount int
}

func (binding *failingBinding) Name() string { return "test-binding" }

func (binding *failingBinding) Validate(config.Snapshot) error { return nil }

func (binding *failingBinding) Apply(context.Context, config.Snapshot) error {
	binding.applyCount++
	if binding.applyCount > 1 {
		return errors.New("apply failed")
	}
	return nil
}

func TestManagerRetainsActiveSnapshotWhenBindingApplyFails(t *testing.T) {
	initial, err := config.NewSnapshot("initial", map[string]any{"value": "one"})
	if err != nil {
		t.Fatal(err)
	}
	updated, err := config.NewSnapshot("updated", map[string]any{"value": "two"})
	if err != nil {
		t.Fatal(err)
	}
	source := testsource.New(initial)
	binding := &failingBinding{}
	manager, err := config.New(
		config.WithSources(source),
		config.WithBindings(binding),
	)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := manager.Load(context.Background()); err != nil {
		t.Fatalf("initial Load() error = %v", err)
	}

	source.Update(updated)
	if _, err := manager.Load(context.Background()); err == nil {
		t.Fatal("updated Load() error = nil, want Binding apply error")
	}
	active, ok := manager.Current()
	if !ok {
		t.Fatal("Current() returned no active snapshot")
	}
	if active.Revision() != initial.Revision() {
		t.Fatalf("active revision = %q, want %q", active.Revision(), initial.Revision())
	}
	if manager.LastRejected() == "" {
		t.Fatal("LastRejected() is empty after Binding apply failure")
	}
}
