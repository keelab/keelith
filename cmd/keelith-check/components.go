/**
 * [INPUT]: packages.LoadSyntax 提供语法树、类型信息和源码位置。
 * [OUTPUT]: checkComponents 返回带文件行号的组件拓扑错误。
 * [POS]: 按 app.New 调用重建静态注册集，交给 app 校验，不执行用户回调。
 * [PROTOCOL]: Update this header on change, then check AGENTS.md
 */
package main

import (
	"fmt"
	"go/ast"
	"go/constant"
	"go/token"
	"go/types"

	"github.com/keelab/keelith/app"
	"golang.org/x/tools/go/packages"
	"golang.org/x/tools/go/types/typeutil"
)

const componentAppPath = "github.com/keelab/keelith/app"

type componentChecker struct {
	info   *types.Info
	locals map[types.Object]ast.Expr
}

func checkComponents(pkg *packages.Package) []string {
	if pkg == nil || pkg.IllTyped || pkg.TypesInfo == nil || pkg.Fset == nil {
		return nil
	}
	c := componentChecker{info: pkg.TypesInfo, locals: make(map[types.Object]ast.Expr)}
	uses := make(map[types.Object]int)
	for _, obj := range c.info.Uses {
		if _, ok := obj.(*types.Var); ok {
			uses[obj]++
		}
	}

	var diagnostics []string
	for _, file := range pkg.Syntax {
		for node := range ast.Preorder(file) {
			switch n := node.(type) {
			case *ast.AssignStmt:
				if n.Tok == token.DEFINE && len(n.Lhs) == 1 && len(n.Rhs) == 1 {
					if id, ok := n.Lhs[0].(*ast.Ident); ok {
						c.bind(id, n.Rhs[0], uses)
					}
				}
			case *ast.ValueSpec:
				if len(n.Names) == 1 && len(n.Values) == 1 {
					c.bind(n.Names[0], n.Values[0], uses)
				}
			case *ast.CallExpr:
				if c.appFunc(n) != "New" {
					continue
				}
				components, ok := c.registrations(n)
				if !ok || len(components) == 0 {
					continue
				}
				if _, err := app.New(app.WithComponents(components...)); err != nil {
					diagnostics = append(diagnostics, fmt.Sprintf("%s: %v", pkg.Fset.Position(n.Pos()), err))
				}
			}
		}
	}
	return diagnostics
}

// 多一次引用就可能改写或传出底层切片。包级变量还可能被其他包改写。
func (c componentChecker) bind(id *ast.Ident, value ast.Expr, uses map[types.Object]int) {
	v, ok := c.info.Defs[id].(*types.Var)
	if ok && v.Parent() != v.Pkg().Scope() && uses[v] == 1 {
		c.locals[v] = value
	}
}

func (c componentChecker) resolve(expr ast.Expr) ast.Expr {
	for {
		expr = ast.Unparen(expr)
		id, ok := expr.(*ast.Ident)
		if !ok {
			return expr
		}
		init := c.locals[c.info.Uses[id]]
		if init == nil || init.End() > id.Pos() {
			return id
		}
		expr = init
	}
}

func (c componentChecker) appFunc(call *ast.CallExpr) string {
	fn := typeutil.StaticCallee(c.info, call)
	if fn == nil || fn.Pkg() == nil || fn.Pkg().Path() != componentAppPath || fn.Signature().Recv() != nil {
		return ""
	}
	return fn.Name()
}

func (c componentChecker) arguments(call *ast.CallExpr) ([]ast.Expr, bool) {
	if !call.Ellipsis.IsValid() {
		return call.Args, true
	}
	lit, ok := c.resolve(call.Args[0]).(*ast.CompositeLit)
	if !ok {
		return nil, false
	}
	return lit.Elts, true
}

func (c componentChecker) registrations(call *ast.CallExpr) ([]app.Component, bool) {
	options, ok := c.arguments(call)
	if !ok {
		return nil, false
	}
	var components []app.Component
	for _, expr := range options {
		option, ok := c.resolve(expr).(*ast.CallExpr)
		if !ok {
			return nil, false
		}
		switch c.appFunc(option) {
		case "WithServers", "WithHooks", "WithLifecycles", "WithIdentity", "WithHealth", "WithStopTimeout":
			continue
		case "WithComponents":
			args, ok := c.arguments(option)
			if !ok {
				return nil, false
			}
			for _, arg := range args {
				component, ok := c.component(arg)
				if !ok {
					return nil, false
				}
				components = append(components, component)
			}
		default:
			return nil, false
		}
	}
	return components, true
}

func (c componentChecker) component(expr ast.Expr) (app.Component, bool) {
	expr = c.resolve(expr)
	if addr, ok := expr.(*ast.UnaryExpr); ok && addr.Op == token.AND {
		expr = c.resolve(addr.X)
	}
	lit, ok := expr.(*ast.CompositeLit)
	if !ok {
		return nil, false
	}
	t, ok := types.Unalias(c.info.TypeOf(lit)).(*types.Named)
	if !ok || t.Obj().Name() != "ComponentFunc" || t.Obj().Pkg().Path() != componentAppPath {
		return nil, false
	}

	// 只复制图数据。StartFunc 和 StopFunc 始终为 nil。
	var component app.ComponentFunc
	structType := t.Underlying().(*types.Struct)
	for index, field := range lit.Elts {
		name := ""
		if kv, ok := field.(*ast.KeyValueExpr); ok {
			name, field = kv.Key.(*ast.Ident).Name, kv.Value
		} else if index < structType.NumFields() {
			name = structType.Field(index).Name()
		} else {
			return nil, false
		}
		switch name {
		case "ComponentName":
			component.ComponentName, ok = c.stringValue(field)
		case "DependsOn":
			component.DependsOn, ok = c.dependencies(field)
		}
		if !ok {
			return nil, false
		}
	}
	return component, true
}

func (c componentChecker) dependencies(expr ast.Expr) ([]string, bool) {
	expr = c.resolve(expr)
	if c.info.Types[expr].IsNil() {
		return nil, true
	}
	lit, ok := expr.(*ast.CompositeLit)
	if !ok {
		return nil, false
	}
	var names []string
	for _, elem := range lit.Elts {
		name, ok := c.stringValue(elem)
		if !ok {
			return nil, false
		}
		names = append(names, name)
	}
	return names, true
}

func (c componentChecker) stringValue(expr ast.Expr) (string, bool) {
	value := c.info.Types[c.resolve(expr)].Value
	if value == nil || value.Kind() != constant.String {
		return "", false
	}
	return constant.StringVal(value), true
}
