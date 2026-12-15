// [INPUT]: Go 错误链和本包的不可变 Error。
// [OUTPUT]: 首个框架错误的提取与字段匹配。
// [POS]: 应用码标识业务错误，避免调用方重复类型断言和字段比较。
// [PROTOCOL]: Update this header on change, then check AGENTS.md

package errors

import "errors"

// As 按标准库的遍历顺序返回首个框架错误。
func As(err error) (*Error, bool) {
	e, ok := errors.AsType[*Error](err)
	return e, ok && e != nil
}

// Code 未匹配时返回零。
func Code(err error) int32 {
	e, _ := As(err)
	return e.Code()
}

// Reason 未匹配时返回空字符串。
func Reason(err error) string {
	e, _ := As(err)
	return e.Reason()
}

// IsCode 仅检查首个框架错误。
func IsCode(err error, code int32) bool {
	e, ok := As(err)
	return ok && e.code == code
}

// IsReason 仅检查首个框架错误。
func IsReason(err error, reason string) bool {
	e, ok := As(err)
	return ok && e.reason == reason
}

// Match 不跨过外层错误匹配其内部原因。
func Match(err error, code int32, reason string) bool {
	e, ok := As(err)
	return ok && e.code == code && e.reason == reason
}
