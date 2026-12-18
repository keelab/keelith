// [INPUT]: 读取模块输入、导出和 Include 的声明顺序。
// [OUTPUT]: 为 Build 和 Validate 连接单值绑定与分组贡献。
// [POS]: 只跨显式声明的模块边界复用原绑定。
// [PROTOCOL]: Update this header on change, then check AGENTS.md

package di

import (
	"fmt"
	"reflect"
	"slices"
	"strings"
)

// ExportGroup 向直接父模块公开指定元素类型和组名的贡献。
// 本地贡献排在前面，再按 Include 顺序追加子模块显式导出的贡献。
func ExportGroup(typePointer any, group string) Option {
	return optionFunc(func(builder *moduleBuilder) error {
		typeOf, err := bindingType(typePointer, "ExportGroup")
		if err != nil {
			return err
		}
		if strings.TrimSpace(group) == "" || strings.TrimSpace(group) != group {
			return fmt.Errorf("%w: invalid export group %q", ErrInvalidModule, group)
		}
		exported := key{typeOf: typeOf, group: group}
		if slices.Contains(builder.exports, exported) {
			return fmt.Errorf("%w: duplicate group export %s", ErrInvalidModule, exported)
		}
		builder.exports = append(builder.exports, exported)
		return nil
	})
}

// Require 声明子模块必须从直接父模块接收的依赖。参数与 Export 相同。
func Require(typePointer any) Option { return RequireNamed(typePointer, "") }

// RequireNamed 声明带名称的父模块输入。
func RequireNamed(typePointer any, name string) Option {
	return optionFunc(func(builder *moduleBuilder) error {
		typeOf, err := bindingType(typePointer, "Require")
		if err != nil {
			return err
		}
		if strings.TrimSpace(name) != name {
			return fmt.Errorf("%w: invalid required qualifier %q", ErrInvalidModule, name)
		}
		required := key{typeOf: typeOf, name: name}
		if slices.Contains(builder.requires, required) {
			return fmt.Errorf("%w: duplicate required input %s", ErrInvalidModule, required)
		}
		builder.requires = append(builder.requires, required)
		return nil
	})
}

// ParentInput 指定 IncludeWith 从父模块传入的绑定。
type ParentInput struct {
	key key
}

// FromParent 按类型选择父模块可见的单值绑定。
func FromParent(typePointer any) ParentInput { return FromParentNamed(typePointer, "") }

// FromParentNamed 按类型和名称选择父模块可见的单值绑定。
func FromParentNamed(typePointer any, name string) ParentInput {
	typeOf := reflect.TypeOf(typePointer)
	if typeOf == nil || typeOf.Kind() != reflect.Pointer {
		return ParentInput{}
	}
	return ParentInput{key: key{typeOf: typeOf.Elem(), name: name}}
}

// IncludeWith 只为本次组合绑定输入，不修改原模块。
func IncludeWith(module Module, inputs ...ParentInput) Option {
	snapshot := slices.Clone(inputs)
	return optionFunc(func(builder *moduleBuilder) error {
		child := module
		for _, input := range snapshot {
			if input.key.typeOf == nil || strings.TrimSpace(input.key.name) != input.key.name {
				return fmt.Errorf("%w: invalid FromParent input for module %q", ErrInvalidModule, child.name)
			}
			child.inputs = append(child.inputs, input.key)
		}
		return Include(child).apply(builder)
	})
}

func bindingType(typePointer any, operation string) (reflect.Type, error) {
	typeOf := reflect.TypeOf(typePointer)
	if typeOf == nil || typeOf.Kind() != reflect.Pointer {
		return nil, fmt.Errorf("%w: %s requires a pointer to type", ErrInvalidModule, operation)
	}
	return typeOf.Elem(), nil
}

// 子模块先聚合分组，父模块才能按 Include 顺序读取显式再导出的贡献。
func (builder *builder) connectModules(postorder []Module) error {
	for _, module := range postorder {
		for _, child := range module.includes {
			for _, exported := range child.exports {
				visible := scopedKey{module: module.name, key: exported}
				source := scopedKey{module: child.name, key: exported}
				if exported.group != "" {
					builder.groups[visible] = append(builder.groups[visible], builder.groups[source]...)
					continue
				}
				if previous, duplicate := builder.imports[visible]; duplicate {
					return fmt.Errorf("%w: module %s imports %s from %s and %s",
						ErrDuplicateProvider, module.name, exported, previous.module, child.name)
				}
				builder.imports[visible] = source
			}
		}
		for _, exported := range module.exports {
			if exported.group != "" {
				if len(builder.groups[scopedKey{module: module.name, key: exported}]) != 0 {
					continue
				}
			} else if _, exists := builder.lookup(module.name, exported); exists {
				continue
			}
			return fmt.Errorf("%w: module %s exports missing %s", ErrMissingProvider, module.name, exported)
		}
	}
	// 先连接父模块的输入。每条反向边只指向已解析的绑定，不产生导入环。
	for _, module := range slices.Backward(postorder) {
		for _, child := range module.includes {
			if err := builder.bindInputs(module.name, child); err != nil {
				return err
			}
		}
	}
	return nil
}

func (builder *builder) bindInputs(parent string, child Module) error {
	for _, input := range child.inputs {
		if !slices.Contains(child.requires, input) {
			return fmt.Errorf("%w: parent %s supplies undeclared input %s to module %s",
				ErrInvalidModule, parent, input, child.name)
		}
	}
	for _, required := range child.requires {
		if !slices.Contains(child.inputs, required) {
			return fmt.Errorf("%w: module %s requires explicit input %s from parent %s",
				ErrMissingProvider, child.name, required, parent)
		}
	}
	for _, input := range child.inputs {
		visible := scopedKey{module: child.name, key: input}
		if _, exists := builder.imports[visible]; exists || builder.bindings[visible] != nil {
			return fmt.Errorf("%w: module %s input %s already bound", ErrDuplicateProvider, child.name, input)
		}
		resolved, exists := builder.lookup(parent, input)
		if !exists {
			return fmt.Errorf("%w: module %s requires %s from parent %s", ErrMissingProvider, child.name, input, parent)
		}
		builder.imports[visible] = resolved
	}
	return nil
}
