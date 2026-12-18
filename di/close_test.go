// [INPUT]: 使用计数资源和失败构造函数触发清理路径。
// [OUTPUT]: 验证 WithClose 的所有权、释放顺序和错误链。
// [POS]: 通过 di 的注册与构图接口验证生命周期边界。
// [PROTOCOL]: Update this header on change, then check AGENTS.md

package di

import (
	"errors"
	"io"
	"slices"
	"strings"
	"testing"

	"github.com/keelab/keelith/app"
)

type closeResource struct{ close func() error }

func (r *closeResource) Close() error { return r.close() }

type closeComponent struct {
	app.Component
	*closeResource
}

func TestWithCloseOwnership(t *testing.T) {
	for _, owned := range []bool{false, true} {
		var options []ProviderOption
		want := 0
		if owned {
			options = append(options, WithClose())
			want = 1
		}
		calls := 0
		module := MustModule("shared",
			Provide(func() (*closeResource, error) {
				return &closeResource{func() error { calls++; return nil }}, nil
			}, options...),
			Provide(func(a, b *closeResource) bool { return a == b }),
		)
		graph, shared, err := Build[bool](t.Context(), module)
		if err != nil || !shared || calls != 0 {
			t.Fatalf("Build: shared=%t closes=%d err=%v", shared, calls, err)
		}
		for range 2 {
			if err := graph.Close(t.Context()); err != nil {
				t.Fatal(err)
			}
		}
		if calls != want {
			t.Fatalf("owned=%t: closes=%d, want %d", owned, calls, want)
		}
	}
}

func TestWithCloseRollback(t *testing.T) {
	buildErr := errors.New("build")
	closeErr := errors.New("close")
	var order []string
	module := MustModule("rollback",
		Provide(func() *closeResource {
			return &closeResource{func() error { order = append(order, "first"); return nil }}
		}, WithClose()),
		Provide(func(*closeResource) io.Closer {
			return &closeResource{func() error { order = append(order, "second"); return closeErr }}
		}, WithClose()),
		Provide(func(io.Closer) (bool, error) { return false, buildErr }),
	)
	_, _, err := Build[bool](t.Context(), module)
	for _, target := range []error{ErrProviderFailed, buildErr, ErrCleanupFailed, closeErr} {
		if !errors.Is(err, target) {
			t.Fatalf("Build error %v does not wrap %v", err, target)
		}
	}
	if !slices.Equal(order, []string{"second", "first"}) {
		t.Fatalf("close order: %v", order)
	}
}

func TestWithCloseRejectsConflicts(t *testing.T) {
	type outputs struct {
		Out
		Resource *closeResource
	}
	newResource := func() *closeResource { return nil }
	for name, option := range map[string]Option{
		"non-closer": Provide(func() int { return 0 }, WithClose()),
		"out":        Provide(func() outputs { return outputs{} }, WithClose()),
		"cleanup":    Provide(func() (*closeResource, Cleanup, error) { return nil, nil, nil }, WithClose()),
		"component":  Provide(func() *closeComponent { return nil }, As((*io.Closer)(nil)), WithClose()),
		"value":      Value(&closeResource{}, WithClose()),
		"override":   OverrideValue(&closeResource{}, WithClose()),
		"decorator":  Decorate(func(r *closeResource) *closeResource { return r }, WithClose()),
		"transient":  Provide(newResource, Transient(), WithClose()),
		"scope last": Provide(newResource, WithClose(), Transient()),
		"duplicate":  Provide(newResource, WithClose(), WithClose()),
	} {
		_, err := NewModule("invalid", option)
		if !errors.Is(err, ErrInvalidProvider) || !strings.Contains(err.Error(), "WithClose") {
			t.Errorf("%s: got %v", name, err)
		}
	}
}

func TestWithCloseRuntimeGuards(t *testing.T) {
	for _, test := range []struct {
		constructor func() io.Closer
		want        error
	}{
		{func() io.Closer { return nil }, ErrProviderFailed},
		{func() io.Closer { return (*closeResource)(nil) }, ErrProviderFailed},
		{func() io.Closer { return &closeComponent{} }, ErrInvalidProvider},
	} {
		module := MustModule("interface", Provide(test.constructor, WithClose()))
		if _, _, err := Build[io.Closer](t.Context(), module); !errors.Is(err, test.want) {
			t.Errorf("Build: got %v, want %v", err, test.want)
		}
	}
	module := MustModule("lazy",
		Provide(func() *closeResource { return &closeResource{} }, WithClose()),
		Provide(func(Lazy[*closeResource]) bool { return true }),
	)
	if _, err := Validate[bool](module); !errors.Is(err, ErrInvalidProvider) {
		t.Errorf("lazy Validate: got %v, want ErrInvalidProvider", err)
	}
	if _, _, err := Build[bool](t.Context(), module); !errors.Is(err, ErrInvalidProvider) {
		t.Errorf("lazy Build: got %v, want ErrInvalidProvider", err)
	}
}

func TestWithCloseRejectsLateConstruction(t *testing.T) {
	module := MustModule("indirect",
		Provide(func() *closeResource {
			t.Fatal("constructed a resource after Build")
			return nil
		}, WithClose()),
		Provide(func(*closeResource) int { return 1 }),
		Provide(func(lazy Lazy[int]) Lazy[int] { return lazy }),
	)
	graph, lazy, err := Build[Lazy[int]](t.Context(), module)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := lazy.Get(); !errors.Is(err, ErrInvalidProvider) {
		t.Errorf("lazy Get: got %v, want ErrInvalidProvider", err)
	}
	if err := graph.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
}
