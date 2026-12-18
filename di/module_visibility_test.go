// [INPUT]: 使用公开的模块声明构造跨模块依赖图。
// [OUTPUT]: 验证分组顺序、输入隔离和多输出环路。
// [POS]: 同时检查 Validate 与 Build 的模块边界。
// [PROTOCOL]: Update this header on change, then check AGENTS.md

package di

import (
	"context"
	"errors"
	"slices"
	"testing"
)

type visibilityInput struct {
	In
	Names []string `di:",group=services"`
}

func checkVisibilityError[T any](t *testing.T, module Module, want error) {
	t.Helper()
	if _, err := Validate[T](module); !errors.Is(err, want) {
		t.Fatalf("Validate: %v, want %v", err, want)
	}
	if _, _, err := Build[T](t.Context(), module); !errors.Is(err, want) {
		t.Fatalf("Build: %v, want %v", err, want)
	}
}

func TestExportGroupAggregatesOnlyExplicitExports(t *testing.T) {
	export := ExportGroup((*string)(nil), "services")
	group := Grouped("services")
	first := MustModule("first", Value("a", group), Value("private", Grouped("other")), export)
	second := MustModule("second", Value("b", group), export)
	private := MustModule("private", Value("hidden", group))
	for _, tc := range []struct {
		child Module
		want  []string
	}{
		{MustModule("middle", Include(first)), []string{}},
		{MustModule("middle", Include(first, private), export), []string{"a"}},
		{MustModule("middle", Include(first, second), export), []string{"a", "b"}},
		{MustModule("middle", Include(second, first), Value("local", group), export), []string{"local", "b", "a"}},
	} {
		root := MustModule("root", Include(tc.child), Provide(func(in visibilityInput) []string { return in.Names }))
		if _, err := Validate[[]string](root); err != nil {
			t.Fatal(err)
		}
		graph, got, err := Build[[]string](t.Context(), root)
		if err != nil {
			t.Fatal(err)
		}
		if err := graph.Close(t.Context()); err != nil {
			t.Fatal(err)
		}
		if got == nil || !slices.Equal(got, tc.want) {
			t.Fatalf("services = %v, want %v", got, tc.want)
		}
	}
}

func TestExportGroupChecksEachBindingInItsOwnModule(t *testing.T) {
	child := MustModule("child", Value("ok", Grouped("services")),
		Provide(func(int) string { return "bad" }, Grouped("services")),
		ExportGroup((*string)(nil), "services"))
	root := MustModule("root", Value(1), Include(child), Provide(func(in visibilityInput) []string { return in.Names }))
	checkVisibilityError[[]string](t, root, ErrMissingProvider)
}

func TestIncludeWithBindsExplicitParentInput(t *testing.T) {
	type pool struct{ id int }
	type repo struct{ db *pool }
	type repositories struct {
		In
		All []repo `di:",group=repos"`
	}
	feature := func(name string) Module {
		return MustModule(name, Require((**pool)(nil)),
			Provide(func(db *pool) repo { return repo{db} }, Grouped("repos")),
			ExportGroup((*repo)(nil), "repos"))
	}
	var created, closed int
	root := MustModule("root", Provide(func() (*pool, Cleanup, error) {
		created++
		return &pool{created}, func(context.Context) error { closed++; return nil }, nil
	}), IncludeWith(feature("a"), FromParent((**pool)(nil))), IncludeWith(feature("b"), FromParent((**pool)(nil))),
		Provide(func(in repositories) []repo { return in.All }))
	if _, err := Validate[[]repo](root); err != nil || created != 0 {
		t.Fatalf("Validate: created=%d err=%v", created, err)
	}
	graph, repos, err := Build[[]repo](t.Context(), root)
	if err != nil {
		t.Fatal(err)
	}
	if err := graph.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(repos) != 2 || repos[0].db != repos[1].db || created != 1 || closed != 1 {
		t.Fatalf("repos=%v created=%d closed=%d", repos, created, closed)
	}
}

func TestIncludeWithReportsInvalidParentInput(t *testing.T) {
	feature := MustModule("feature", Require((*int)(nil)))
	if _, err := NewModule("root", IncludeWith(feature, FromParent(nil))); !errors.Is(err, ErrInvalidModule) {
		t.Fatalf("NewModule: %v, want ErrInvalidModule", err)
	}
	input := FromParent((*int)(nil))
	checkVisibilityError[int](t, MustModule("root", Value(1), Include(feature)), ErrMissingProvider)
	checkVisibilityError[int](t, MustModule("root", IncludeWith(feature, input)), ErrMissingProvider)
	checkVisibilityError[int](t, MustModule("root", Value(1), IncludeWith(feature, input, input)), ErrDuplicateProvider)
	wrong := IncludeWith(feature, FromParent((*string)(nil)))
	checkVisibilityError[int](t, MustModule("root", Value(1), wrong), ErrInvalidModule)
}

func TestBuildDetectsMultiOutputProviderCycle(t *testing.T) {
	type outputs struct {
		Out
		Pool int
		Name string `di:",group=services"`
	}
	// 从分组进入构造函数，再经子模块请求同一构造函数的另一个输出。
	feature := MustModule("feature", Require((*int)(nil)),
		Provide(func(int) bool { return true }), Export((*bool)(nil)))
	root := MustModule("root", IncludeWith(feature, FromParent((*int)(nil))),
		Provide(func(bool) outputs { return outputs{} }),
		Provide(func(in visibilityInput) []string { return in.Names }))
	checkVisibilityError[[]string](t, root, ErrDependencyCycle)
}
