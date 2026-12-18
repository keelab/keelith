/**
 * [INPUT]: packages.LoadSyntax 读取内存中的组件注册示例。
 * [OUTPUT]: 验证实例隔离、跨选项依赖和动态注册跳过规则。
 * [POS]: 只测试 checkComponents，不启动应用或命令行。
 * [PROTOCOL]: Update this header on change, then check AGENTS.md
 */
package main

import (
	"path/filepath"
	"strings"
	"testing"

	"golang.org/x/tools/go/packages"
)

func TestCheckComponents(t *testing.T) {
	const source = `package demo
import a "github.com/keelab/keelith/app"
type C = a.ComponentFunc
const ready = "postgres-" + "ready"
func build(dynamic a.Option, name string, mutate func([]a.Component)) {
	deps := []string{"postgres-reday"}
	components := []a.Component{C{ComponentName: ready}, C{ComponentName: "identity-stores", DependsOn: deps}}
	a.New(a.WithComponents(components...))
	worker := &C{ComponentName: "worker", DependsOn: []string{ready}}
	a.New(a.WithComponents(worker), a.WithHooks(), a.WithComponents(C{ComponentName: ready}))
	a.New(a.WithComponents(C{ComponentName: "isolated", DependsOn: []string{ready}}))
	a.New(a.WithComponents(C{ComponentName: "loop", DependsOn: []string{"loop"}}))
	a.New(dynamic, a.WithComponents(C{ComponentName: "x", DependsOn: []string{ready}}))
	a.New(a.WithComponents(C{ComponentName: name}, C{ComponentName: "x", DependsOn: []string{ready}}))
	changed := []a.Component{C{ComponentName: "x", DependsOn: []string{ready}}}
	if name != "" { changed = append(changed, C{ComponentName: ready}) }
	a.New(a.WithComponents(changed...))
	escaped := []a.Component{C{ComponentName: "x", DependsOn: []string{ready}}}
	alias := escaped
	mutate(alias)
	a.New(a.WithComponents(escaped...))
}`
	path, err := filepath.Abs("component_fixture.go")
	if err != nil {
		t.Fatal(err)
	}
	pkgs, err := packages.Load(&packages.Config{
		Mode:    packages.LoadSyntax,
		Overlay: map[string][]byte{path: []byte(source)},
	}, path)
	if err != nil {
		t.Fatal(err)
	}
	if len(pkgs) != 1 || packages.PrintErrors(pkgs) != 0 {
		t.Fatalf("加载组件示例失败: %v", pkgs)
	}
	got := checkComponents(pkgs[0])
	if len(got) != 3 || !strings.Contains(got[0], "component_fixture.go:8:") ||
		!strings.Contains(got[0], `component "identity-stores" requires unknown component "postgres-reday"`) ||
		!strings.Contains(got[1], `component "isolated" requires unknown component "postgres-ready"`) ||
		!strings.Contains(got[2], `component "loop" depends on itself`) {
		t.Fatalf("组件诊断不符: %v", got)
	}
}
