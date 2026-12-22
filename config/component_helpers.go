// [INPUT]: Typed Component declarations, configuration Sources and Manager lifecycle.
// [OUTPUT]: Provides NewComponentManager and LoadComponent composition helpers.
// [POS]: Convenience boundary for the common typed configuration startup path.
// [PROTOCOL]: Update this header on change, then check AGENTS.md

package config

import (
	"context"
	"fmt"
)

// LoadedComponent is the result of constructing and initially loading a typed
// component together with the Manager that owns its lifecycle.
type LoadedComponent[T any] struct {
	Value     T
	Component *Component[T]
	Manager   *Manager
}

// NewComponentManager constructs a typed component and a Manager with the
// component bound as both a validator and a subscriber. It does not load the
// sources.
func NewComponentManager[T any](
	name string,
	path string,
	sources []Source,
	optionList ...ComponentOption[T],
) (*Component[T], *Manager, error) {
	component, err := NewComponent(name, path, optionList...)
	if err != nil {
		return nil, nil, fmt.Errorf("config: create component %q: %w", name, err)
	}
	manager, err := New(
		WithSources(sources...),
		WithBindings(component),
	)
	if err != nil {
		return nil, nil, fmt.Errorf("config: create manager for component %q: %w", name, err)
	}
	return component, manager, nil
}

// LoadComponent constructs a typed component, binds it to a Manager, and
// performs the initial load. The returned value is an independent copy of the
// component's active configuration.
func LoadComponent[T any](
	ctx context.Context,
	name string,
	path string,
	sources []Source,
	optionList ...ComponentOption[T],
) (LoadedComponent[T], error) {
	component, manager, err := NewComponentManager(name, path, sources, optionList...)
	if err != nil {
		return LoadedComponent[T]{}, err
	}
	if _, err := manager.Load(ctx); err != nil {
		return LoadedComponent[T]{}, fmt.Errorf("config: load component %q: %w", name, err)
	}
	value, ok := component.Current()
	if !ok {
		return LoadedComponent[T]{}, fmt.Errorf("config: component %q has no active value after load", name)
	}
	return LoadedComponent[T]{
		Value:     value,
		Component: component,
		Manager:   manager,
	}, nil
}
