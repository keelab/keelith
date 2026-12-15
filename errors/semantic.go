// [INPUT]: Go 错误链和本包的不可变 Error。
// [OUTPUT]: 首个框架错误的提取、字段匹配与协议无关分类。
// [POS]: 应用码标识业务错误，传输层独立映射分类。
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

// Kind 表示协议无关的分类。空值沿用旧版数字码映射。
type Kind string

// 常用跨协议错误分类。
const (
	KindInvalidArgument   Kind = "invalid_argument"
	KindUnauthenticated   Kind = "unauthenticated"
	KindPermissionDenied  Kind = "permission_denied"
	KindNotFound          Kind = "not_found"
	KindConflict          Kind = "conflict"
	KindResourceExhausted Kind = "resource_exhausted"
	KindInternal          Kind = "internal"
	KindUnavailable       Kind = "unavailable"
	KindDeadlineExceeded  Kind = "deadline_exceeded"
)

// WithKind 指定传输语义，不改变 Code 和 Reason。
func WithKind(kind Kind) Option { return optionFunc(func(e *Error) { e.kind = kind }) }

// Kind 返回显式分类。
func (e *Error) Kind() Kind {
	if e == nil {
		return ""
	}
	return e.kind
}

// WithCause 为语义构造器或 Clone 指定内部原因，不参与序列化。
func WithCause(err error) Option { return optionFunc(func(e *Error) { e.cause = err }) }

// WithPublic 允许严格模式公开该错误。标记不经过 Frame 或网络传播。
func WithPublic() Option { return optionFunc(func(e *Error) { e.public = true }) }

// Public 报告本地服务是否允许公开该错误。
func (e *Error) Public() bool { return e != nil && e.public }

// InvalidArgument 使用兼容码 400 构造错误。
func InvalidArgument(reason, message string, options ...Option) *Error {
	e := New(400, reason, message, options...)
	e.kind = KindInvalidArgument
	return e
}

// Unauthenticated 使用兼容码 401 构造错误。
func Unauthenticated(reason, message string, options ...Option) *Error {
	e := New(401, reason, message, options...)
	e.kind = KindUnauthenticated
	return e
}

// PermissionDenied 使用兼容码 403 构造错误。
func PermissionDenied(reason, message string, options ...Option) *Error {
	e := New(403, reason, message, options...)
	e.kind = KindPermissionDenied
	return e
}

// NotFound 使用兼容码 404 构造错误。
func NotFound(reason, message string, options ...Option) *Error {
	e := New(404, reason, message, options...)
	e.kind = KindNotFound
	return e
}

// Conflict 使用兼容码 409 构造错误。
func Conflict(reason, message string, options ...Option) *Error {
	e := New(409, reason, message, options...)
	e.kind = KindConflict
	return e
}

// ResourceExhausted 使用兼容码 429 构造错误。
func ResourceExhausted(reason, message string, options ...Option) *Error {
	e := New(429, reason, message, options...)
	e.kind = KindResourceExhausted
	return e
}

// Internal 使用兼容码 500 构造错误。
func Internal(reason, message string, options ...Option) *Error {
	e := New(500, reason, message, options...)
	e.kind = KindInternal
	return e
}

// Unavailable 使用兼容码 503 构造错误。
func Unavailable(reason, message string, options ...Option) *Error {
	e := New(503, reason, message, options...)
	e.kind = KindUnavailable
	return e
}

// DeadlineExceeded 使用兼容码 504 构造错误。
func DeadlineExceeded(reason, message string, options ...Option) *Error {
	e := New(504, reason, message, options...)
	e.kind = KindDeadlineExceeded
	return e
}
