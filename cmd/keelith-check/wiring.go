// [INPUT]: 读取入口包的类型信息、调用关系和返回值来源。
// [OUTPUT]: 区分运行时构图、静态构造和无法判定的入口。
// [POS]: 严格检查只依据可达代码，不信任注释或 manifest。
// [PROTOCOL]: Update this header on change, then check AGENTS.md

package main

import (
	"fmt"
	"go/types"
	"strings"

	"golang.org/x/tools/go/packages"
	"golang.org/x/tools/go/ssa"
	"golang.org/x/tools/go/ssa/ssautil"
)

const (
	diPath           = "github.com/keelab/keelith/di"
	runtimeBootstrap = "runtime-bootstrap"
	staticWiring     = "static-wiring"
	unknownWiring    = "unknown"
)

func inspectWiringMode(pkg *packages.Package, name string) (string, string) {
	_, loaded := ssautil.Packages([]*packages.Package{pkg}, 0)
	p := loaded[0]
	if p == nil {
		return unknownWiring, "package has no type information"
	}
	p.Build()
	entry := p.Func(name)
	if entry == nil || len(entry.Blocks) == 0 {
		return unknownWiring, fmt.Sprintf("no executable wiring entry %q; a manifest is not an entry", name)
	}

	// 只加载入口包的函数体。外部包能间接访问 di 时，不能把它当作已验证的构造函数。
	importsDI := make(map[*types.Package]bool)
	packages.Visit([]*packages.Package{pkg}, nil, func(dep *packages.Package) {
		for path, child := range dep.Imports {
			if path == diPath || importsDI[child.Types] {
				importsDI[dep.Types] = true
				break
			}
		}
	})
	type target struct {
		fn       *ssa.Function
		deferred bool
	}
	pending := []target{{fn: entry}}
	seen := make(map[target]bool)
	var uncertain string
	for len(pending) > 0 {
		current := pending[0]
		pending = pending[1:]
		if seen[current] {
			continue
		}
		seen[current] = true
		fn := current.fn
		for _, block := range fn.Blocks {
			for _, instr := range block.Instrs {
				call, ok := instr.(ssa.CallInstruction)
				if !ok {
					continue
				}
				if _, builtin := call.Common().Value.(*ssa.Builtin); builtin {
					continue
				}
				callee := call.Common().StaticCallee()
				pos := pkg.Fset.Position(call.Pos())
				if callee == nil {
					// CLI 的回滚闭包逆序调用清理栈，不参与根对象构造。
					if current.deferred && isCleanupCall(call.Common()) {
						continue
					}
					uncertain = fmt.Sprintf("%s: dynamic call in %s", pos, fn.Name())
					continue
				}
				if origin := callee.Origin(); origin != nil {
					callee = origin
				}
				obj := callee.Object()
				if obj != nil && obj.Pkg() != nil {
					if obj.Pkg().Path() == diPath && (obj.Name() == "Build" || obj.Name() == "BuildRoots") {
						return runtimeBootstrap, fmt.Sprintf("%s: %s calls di.%s", pos, fn.Name(), obj.Name())
					}
					if obj.Pkg().Path() == "reflect" && (obj.Name() == "Call" || obj.Name() == "CallSlice") {
						uncertain = fmt.Sprintf("%s: reflective call in %s", pos, fn.Name())
					}
					if obj.Pkg() != pkg.Types && importsDI[obj.Pkg()] {
						uncertain = fmt.Sprintf("%s: external call %s can reach di", pos, callee)
					}
				}
				if callee.Pkg == p {
					_, deferred := instr.(*ssa.Defer)
					pending = append(pending, target{fn: callee, deferred: deferred})
				}
			}
		}
	}
	if uncertain != "" {
		return unknownWiring, uncertain
	}
	if !returnsConstructor(entry) {
		return unknownWiring, fmt.Sprintf("%s: cannot establish a direct root constructor for %s", pkg.Fset.Position(entry.Pos()), name)
	}
	return staticWiring, ""
}

func isCleanupCall(call *ssa.CallCommon) bool {
	sig := call.Signature()
	return !call.IsInvoke() && sig.Params().Len() == 1 && sig.Results().Len() == 1 &&
		sig.Params().At(0).Type().String() == "context.Context" &&
		types.Identical(sig.Results().At(0).Type(), types.Universe.Lookup("error").Type())
}

// 首个返回值必须来自具名构造调用。显式返回 nil 和错误的分支不提供构造证据。
func returnsConstructor(fn *ssa.Function) bool {
	found := false
	for _, block := range fn.Blocks {
		if len(block.Instrs) == 0 {
			continue
		}
		ret, ok := block.Instrs[len(block.Instrs)-1].(*ssa.Return)
		if !ok || len(ret.Results) == 0 {
			continue
		}
		if isErrorReturn(ret) {
			continue
		}
		if !staticReturnValue(ret.Results[0], fn, make(map[ssa.Value]bool)) {
			return false
		}
		found = true
	}
	return found
}

func isErrorReturn(ret *ssa.Return) bool {
	root, ok := ret.Results[0].(*ssa.Const)
	if !ok || !root.IsNil() || len(ret.Results) < 2 {
		return false
	}
	last := ret.Results[len(ret.Results)-1]
	if !types.Identical(last.Type(), types.Universe.Lookup("error").Type()) {
		return false
	}
	value, ok := last.(*ssa.Const)
	return !ok || !value.IsNil()
}

func staticReturnValue(value ssa.Value, fn *ssa.Function, seen map[ssa.Value]bool) bool {
	if value == nil || seen[value] {
		return false
	}
	seen[value] = true
	defer delete(seen, value)

	switch value := value.(type) {
	case *ssa.Call:
		callee := value.Call.StaticCallee()
		if callee == nil {
			return false
		}
		if origin := callee.Origin(); origin != nil {
			callee = origin
		}
		if callee.Pkg != fn.Pkg {
			return namedConstructor(callee)
		}
		return callee != fn && namedConstructor(callee) && hasConstructedResult(callee)
	case *ssa.Extract:
		return value.Index == 0 && staticReturnValue(value.Tuple, fn, seen)
	case *ssa.MakeInterface:
		return staticReturnValue(value.X, fn, seen)
	case *ssa.ChangeInterface:
		return staticReturnValue(value.X, fn, seen)
	case *ssa.ChangeType:
		return staticReturnValue(value.X, fn, seen)
	case *ssa.Convert:
		return staticReturnValue(value.X, fn, seen)
	case *ssa.Phi:
		if len(value.Edges) == 0 {
			return false
		}
		for _, edge := range value.Edges {
			if !staticReturnValue(edge, fn, seen) {
				return false
			}
		}
		return true
	default:
		return false
	}
}

func namedConstructor(fn *ssa.Function) bool {
	if fn.Object() == nil || fn.Signature.Recv() != nil {
		return false
	}
	name := fn.Object().Name()
	return strings.HasPrefix(name, "New") || strings.HasPrefix(name, "new")
}

// 仅凭 New 前缀不能证明构造。排除只返回参数、全局缓存或 nil 的同包函数。
func hasConstructedResult(fn *ssa.Function) bool {
	for _, block := range fn.Blocks {
		if len(block.Instrs) == 0 {
			continue
		}
		ret, ok := block.Instrs[len(block.Instrs)-1].(*ssa.Return)
		if !ok || len(ret.Results) == 0 {
			continue
		}
		switch value := ret.Results[0].(type) {
		case *ssa.Const, *ssa.Parameter, *ssa.Global:
			continue
		case *ssa.UnOp:
			if _, global := value.X.(*ssa.Global); global {
				continue
			}
		}
		return true
	}
	return false
}
