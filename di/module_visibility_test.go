// [INPUT]: 使用公开的模块声明构造跨模块依赖图。
// [OUTPUT]: 验证分组顺序、输入隔离和多输出环路。
// [POS]: 同时检查 Validate 与 Build 的模块边界。
// [PROTOCOL]: Update this header on change, then check AGENTS.md

package di

import (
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
