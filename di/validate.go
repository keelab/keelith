// [INPUT]: 读取模块连接后的根绑定、分组成员和构造签名。
// [OUTPUT]: Validate 不执行构造函数，返回可达提供者或依赖错误。
// [POS]: 与 Build 共用可见性、作用域、环路检查和图描述。
// [PROTOCOL]: Update this header on change, then check AGENTS.md

package di

import (
	"context"
	"fmt"
	"reflect"
)

// Validate checks that root T is reachable without constructing providers.
func Validate[T any](modules ...Module) (Description, error) {
	root := reflect.TypeFor[T]()
	builder, err := newBuilder(context.Background(), modules)
	if err != nil {
		return Description{}, err
	}
	resolvedRoot, err := builder.rootBinding(key{typeOf: root})
	if err != nil {
		return Description{}, err
	}
	if err := builder.validateBinding(resolvedRoot, ApplicationScope, make(map[*binding]bool)); err != nil {
		return Description{}, err
	}
	return builder.description(root), nil
}

func (builder *builder) validateBinding(binding *binding, scope Scope, visited map[*binding]bool) error {
	if err := builder.enter(binding, scope); err != nil {
		return err
	}
	defer func() { builder.visiting = builder.visiting[:len(builder.visiting)-1] }()
	if visited[binding] {
		return nil
	}
	if err := builder.validateInputs(binding.provider, nil, visited); err != nil {
		return err
	}
	builder.visiting[len(builder.visiting)-1].decorating = true
	for _, decorator := range binding.decorators {
		if err := builder.validateInputs(decorator, binding.provider.outputs[binding.output].typeOf, visited); err != nil {
			return fmt.Errorf("decorator %s: %w", decorator.displayName, err)
		}
	}
	visited[binding] = true
	return nil
}

func (builder *builder) validateInputs(item *provider, decorated reflect.Type, visited map[*binding]bool) error {
	builder.providerDescription(item)
	if item.function == nil {
		return nil
	}
	visit := func(required key, optional bool) error {
		resolved, exists := builder.lookup(item.module, required)
		if !exists {
			if optional {
				return nil
			}
			return fmt.Errorf("%w: module %s requires %s", ErrMissingProvider, item.module, required)
		}
		return builder.validateBinding(builder.bindings[resolved], item.scope, visited)
	}
	for parameter := range item.function.Ins() {
		switch {
		case parameter == contextType:
			continue
		case parameter == decorated:
			// 与 invoke 一致，只有首个同类型参数接收被装饰的值。
			decorated = nil
		case parameter.Kind() == reflect.Struct && embedsMarker(parameter, inType):
			for field := range parameter.Fields() {
				if field.Anonymous && field.Type == inType {
					continue
				}
				if !field.IsExported() {
					return fmt.Errorf("%w: In field %s is not exported", ErrInvalidProvider, field.Name)
				}
				name, group, optional, err := parseTag(field.Tag.Get("di"))
				if err != nil {
					return err
				}
				if group == "" {
					if err := visit(key{typeOf: field.Type, name: name}, optional); err != nil {
						return err
					}
					continue
				}
				if field.Type.Kind() != reflect.Slice {
					return fmt.Errorf("%w: group field %s must be a slice", ErrInvalidProvider, field.Name)
				}
				groupKey := scopedKey{module: item.module, key: key{typeOf: field.Type.Elem(), group: group}}
				for _, member := range builder.groups[groupKey] {
					if err := builder.validateBinding(member, item.scope, visited); err != nil {
						return err
					}
				}
			}
		case parameter.Implements(reflect.TypeFor[lazyDescriptor]()):
			lazy, err := builder.lazyBinding(item.module, parameter)
			if err != nil {
				return err
			}
			if err := builder.validateBinding(lazy, item.scope, visited); err != nil {
				return err
			}
		default:
			if err := visit(key{typeOf: parameter}, false); err != nil {
				return err
			}
		}
	}
	return nil
}
