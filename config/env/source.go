// Package env provides prefix-scoped environment configuration snapshots.
package env

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/keelab/keelith/config"
)

const defaultPollInterval = time.Second

var (
	// ErrInvalidOption reports an invalid environment source option.
	ErrInvalidOption = errors.New("config/env: invalid option")
	// ErrDuplicatePath reports environment keys that normalize to one path.
	ErrDuplicatePath = errors.New("config/env: duplicate normalized path")
	// ErrPathConflict reports a scalar key that is also used as a parent path.
	ErrPathConflict = errors.New("config/env: conflicting normalized path")
)

// Parser converts one environment string into a configuration value.
type Parser func(path []string, value string) (any, error)

// Option configures a Source.
type Option interface {
	apply(*options) error
}

type optionFunc func(*options) error

func (f optionFunc) apply(options *options) error {
	return f(options)
}

type options struct {
	separator    string
	pollInterval time.Duration
	environ      func() []string
	parser       Parser
	loadOnly     bool
	namespace    []string
	allowed      map[string]struct{}
}

// WithSeparator sets the nested-key separator. The default is "__".
func WithSeparator(separator string) Option {
	return optionFunc(func(options *options) error {
		if separator == "" || strings.Contains(separator, "=") {
			return fmt.Errorf("%w: separator is invalid", ErrInvalidOption)
		}
		options.separator = separator
		return nil
	})
}

// WithPollInterval sets the interval used by Watch.
func WithPollInterval(interval time.Duration) Option {
	return optionFunc(func(options *options) error {
		if interval <= 0 {
			return fmt.Errorf("%w: poll interval must be positive", ErrInvalidOption)
		}
		options.pollInterval = interval
		return nil
	})
}

// WithEnviron replaces os.Environ, primarily for deterministic hosts and
// tests.
func WithEnviron(environ func() []string) Option {
	return optionFunc(func(options *options) error {
		if environ == nil {
			return fmt.Errorf("%w: environ function is nil", ErrInvalidOption)
		}
		options.environ = environ
		return nil
	})
}

// WithParser converts selected values instead of retaining strings.
func WithParser(parser Parser) Option {
	return optionFunc(func(options *options) error {
		if parser == nil {
			return fmt.Errorf("%w: parser is nil", ErrInvalidOption)
		}
		options.parser = parser
		return nil
	})
}

// WithLoadOnly disables watching for this environment source.
// The Source still supports Load and can be used by Manager startup.
func WithLoadOnly() Option {
	return optionFunc(func(options *options) error {
		options.loadOnly = true
		return nil
	})
}

// WithNamespace prefixes every emitted path with namespace.
// For example, namespace "server" maps APP__PORT to server.port.
func WithNamespace(namespace string) Option {
	return optionFunc(func(options *options) error {
		path, err := normalizePath(namespace)
		if err != nil {
			return fmt.Errorf("%w: namespace %q is invalid: %w", ErrInvalidOption, namespace, err)
		}
		options.namespace = path
		return nil
	})
}

// WithAllowedFields limits emitted paths to the listed source-local fields.
// Parent paths include their nested children.
func WithAllowedFields(fields ...string) Option {
	return optionFunc(func(options *options) error {
		if len(fields) == 0 {
			return fmt.Errorf("%w: allowed fields are empty", ErrInvalidOption)
		}
		if options.allowed == nil {
			options.allowed = make(map[string]struct{}, len(fields))
		}
		for _, field := range fields {
			path, err := normalizePath(field)
			if err != nil {
				return fmt.Errorf("%w: allowed field %q is invalid: %w", ErrInvalidOption, field, err)
			}
			options.allowed[strings.Join(path, ".")] = struct{}{}
		}
		return nil
	})
}

// Source maps PREFIX_FOO__BAR to the path foo.bar.
type Source struct {
	prefix       string
	separator    string
	pollInterval time.Duration
	environ      func() []string
	parser       Parser
	loadOnly     bool
	namespace    []string
	allowed      map[string]struct{}
}

// New constructs a prefix-scoped environment Source.
func New(prefix string, optionList ...Option) (*Source, error) {
	prefix = strings.TrimSpace(prefix)
	if prefix == "" || strings.Contains(prefix, "=") {
		return nil, fmt.Errorf("%w: prefix is invalid", ErrInvalidOption)
	}
	settings := options{
		separator:    "__",
		pollInterval: defaultPollInterval,
		environ:      defaultEnviron,
		parser: func(_ []string, value string) (any, error) {
			return value, nil
		},
	}
	for index, option := range optionList {
		if option == nil {
			return nil, fmt.Errorf("%w: option %d is nil", ErrInvalidOption, index)
		}
		if err := option.apply(&settings); err != nil {
			return nil, fmt.Errorf("config/env: option %d: %w", index, err)
		}
	}
	return &Source{
		prefix:       prefix,
		separator:    settings.separator,
		pollInterval: settings.pollInterval,
		environ:      settings.environ,
		parser:       settings.parser,
		loadOnly:     settings.loadOnly,
		namespace:    append([]string(nil), settings.namespace...),
		allowed:      cloneAllowed(settings.allowed),
	}, nil
}

// NewScoped constructs an environment Source with a namespace and optional
// source-local field allowlist. An empty allowlist leaves all source fields
// enabled.
func NewScoped(
	prefix string,
	namespace string,
	allowedFields []string,
	optionList ...Option,
) (*Source, error) {
	options := make([]Option, 0, len(optionList)+2)
	if strings.TrimSpace(namespace) != "" {
		options = append(options, WithNamespace(namespace))
	}
	if len(allowedFields) > 0 {
		options = append(options, WithAllowedFields(allowedFields...))
	}
	options = append(options, optionList...)
	return New(prefix, options...)
}

// LoadOnly reports whether this Source intentionally has no watch lifecycle.
func (s *Source) LoadOnly() bool {
	return s != nil && s.loadOnly
}

// Load captures a complete deterministic snapshot of selected variables.
func (s *Source) Load(ctx context.Context) (config.Snapshot, error) {
	if ctx == nil {
		return config.Snapshot{}, fmt.Errorf("%w: context is nil", ErrInvalidOption)
	}
	if err := context.Cause(ctx); err != nil {
		return config.Snapshot{}, err
	}
	type entry struct {
		key   string
		value string
	}
	entries := make([]entry, 0)
	for _, raw := range s.environ() {
		key, value, found := strings.Cut(raw, "=")
		if !found || !strings.HasPrefix(key, s.prefix) {
			continue
		}
		entries = append(entries, entry{key: key, value: value})
	}
	sort.Slice(entries, func(left, right int) bool {
		return entries[left].key < entries[right].key
	})

	values := make(map[string]any)
	seen := make(map[string]string, len(entries))
	hasher := sha256.New()
	for _, entry := range entries {
		path, err := s.path(entry.key)
		if err != nil {
			return config.Snapshot{}, err
		}
		if !s.isAllowed(path) {
			continue
		}
		path = append(append([]string(nil), s.namespace...), path...)
		normalized := strings.Join(path, ".")
		if previous, duplicate := seen[normalized]; duplicate {
			return config.Snapshot{}, fmt.Errorf("%w: %s and %s become %s", ErrDuplicatePath, previous, entry.key, normalized)
		}
		for existing, previous := range seen {
			if strings.HasPrefix(existing, normalized+".") ||
				strings.HasPrefix(normalized, existing+".") {
				return config.Snapshot{}, fmt.Errorf(
					"%w: %s and %s conflict at %s/%s",
					ErrPathConflict,
					previous,
					entry.key,
					existing,
					normalized,
				)
			}
		}
		seen[normalized] = entry.key
		parsed, err := s.parser(append([]string(nil), path...), entry.value)
		if err != nil {
			return config.Snapshot{}, fmt.Errorf(
				"config/env: parse %s: %w",
				entry.key,
				err,
			)
		}
		set(values, path, parsed)
		_, _ = hasher.Write([]byte(entry.key))
		_, _ = hasher.Write([]byte{0})
		_, _ = hasher.Write([]byte(entry.value))
		_, _ = hasher.Write([]byte{0})
	}
	revision := "sha256:" + hex.EncodeToString(hasher.Sum(nil))
	return config.NewSnapshot(revision, values)
}

// Watch polls the selected environment snapshot and emits revisions.
func (s *Source) Watch(ctx context.Context) (config.Watcher, error) {
	if s.LoadOnly() {
		return nil, config.ErrLoadOnlySource
	}
	if ctx == nil {
		return nil, fmt.Errorf("%w: context is nil", ErrInvalidOption)
	}
	initial, err := s.Load(ctx)
	if err != nil {
		return nil, err
	}
	return &watcher{
		source:       s,
		lastRevision: initial.Revision(),
		closed:       make(chan struct{}),
	}, nil
}

func (s *Source) path(key string) ([]string, error) {
	relative := strings.TrimPrefix(key, s.prefix)
	relative = strings.TrimPrefix(relative, "_")
	if relative == "" {
		return nil, fmt.Errorf("%w: %s has an empty path", ErrInvalidOption, key)
	}
	segments := strings.Split(relative, s.separator)
	for index, segment := range segments {
		segment = strings.ToLower(strings.TrimSpace(segment))
		if segment == "" {
			return nil, fmt.Errorf(
				"%w: %s has an empty path segment",
				ErrInvalidOption,
				key,
			)
		}
		segments[index] = segment
	}
	return segments, nil
}

func (s *Source) isAllowed(path []string) bool {
	if len(s.allowed) == 0 {
		return true
	}
	normalized := strings.Join(path, ".")
	for allowed := range s.allowed {
		if normalized == allowed || strings.HasPrefix(normalized, allowed+".") {
			return true
		}
	}
	return false
}

func normalizePath(raw string) ([]string, error) {
	segments := strings.Split(strings.TrimSpace(raw), ".")
	if len(segments) == 0 {
		return nil, fmt.Errorf("path is empty")
	}
	for index, segment := range segments {
		segment = strings.ToLower(strings.TrimSpace(segment))
		if segment == "" || strings.Contains(segment, "=") {
			return nil, fmt.Errorf("path segment %q is invalid", segment)
		}
		segments[index] = segment
	}
	return segments, nil
}

func cloneAllowed(source map[string]struct{}) map[string]struct{} {
	if len(source) == 0 {
		return nil
	}
	clone := make(map[string]struct{}, len(source))
	for field := range source {
		clone[field] = struct{}{}
	}
	return clone
}

type watcher struct {
	source       *Source
	lastRevision string
	closed       chan struct{}
	closeOnce    sync.Once
}

func (w *watcher) Next(ctx context.Context) (config.Snapshot, error) {
	if ctx == nil {
		return config.Snapshot{}, fmt.Errorf("%w: context is nil", ErrInvalidOption)
	}
	ticker := time.NewTicker(w.source.pollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return config.Snapshot{}, context.Cause(ctx)
		case <-w.closed:
			return config.Snapshot{}, config.ErrWatcherClosed
		case <-ticker.C:
			snapshot, err := w.source.Load(ctx)
			if err != nil {
				return config.Snapshot{}, err
			}
			if snapshot.Revision() == w.lastRevision {
				continue
			}
			w.lastRevision = snapshot.Revision()
			return snapshot, nil
		}
	}
}

func (w *watcher) Close() error {
	w.closeOnce.Do(func() { close(w.closed) })
	return nil
}

func set(values map[string]any, path []string, value any) {
	current := values
	for _, segment := range path[:len(path)-1] {
		next, ok := current[segment].(map[string]any)
		if !ok {
			next = make(map[string]any)
			current[segment] = next
		}
		current = next
	}
	current[path[len(path)-1]] = value
}
