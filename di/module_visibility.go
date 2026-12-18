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
	return nil
}
