// [INPUT]: authz 中间件、授权器与 Principal/Operation 上下文。
// [OUTPUT]: 执行失败可显式映射，拒绝决策仍为 403。
// [POS]: 验证授权失败分类不再被统一压成 500。
// [PROTOCOL]: Update this header on change, then check AGENTS.md

package authz_test

import (
	"context"
	"errors"
	"testing"
	"time"

	kerrors "github.com/keelab/keelith/errors"
	"github.com/keelab/keelith/middleware"
	"github.com/keelab/keelith/operation"
	"github.com/keelab/keelith/security"
	"github.com/keelab/keelith/security/authz"
)

// authzContext 构造带 Principal 和 Operation 的上下文。
func authzContext(t *testing.T) context.Context {
	t.Helper()
	target, err := operation.New("http", "test", "read", operation.KindUnary)
	if err != nil {
		t.Fatalf("operation.New: %v", err)
	}
	principal, err := security.NewPrincipal(security.PrincipalSpec{
		Subject:   "user-1",
		ExpiresAt: time.Now().Add(time.Hour),
	})
	if err != nil {
		t.Fatalf("NewPrincipal: %v", err)
	}
	return security.WithPrincipal(operation.WithContext(context.Background(), target), principal)
}

// runAuthz 执行授权中间件并返回其错误。
func runAuthz(ctx context.Context, t *testing.T, mw middleware.Middleware) error {
	t.Helper()
	handler := mw(func(context.Context, any) (any, error) {
		return "reached", nil
	})
	response, err := handler(ctx, nil)
	if err == nil && response != "reached" {
		t.Fatalf("handler response = %v, want reached", response)
	}
	return err
}

func TestAuthzExecutionFailureIsMappable(t *testing.T) {
	// 参数错误映射为 400，存储故障映射为 503。
	cause := errors.New("invalid argument: empty resource")
	authorizer := authz.AuthorizerFunc(func(context.Context, security.Principal, operation.Operation, any) (authz.Decision, error) {
		return authz.Decision{}, cause
	})
	mw, err := authz.MiddlewareWithErrorMapper(authorizer, func(error) *kerrors.Error {
		return kerrors.InvalidArgument("BAD_INPUT", "invalid input")
	})
	if err != nil {
		t.Fatalf("MiddlewareWithErrorMapper: %v", err)
	}

	handlerErr := runAuthz(authzContext(t), t, mw)
	if handlerErr == nil {
		t.Fatal("an authorizer failure must reject the request")
	}
	if code := kerrors.Code(handlerErr); code != 400 {
		t.Fatalf("Code = %d, want 400", code)
	}
	if !errors.Is(handlerErr, cause) {
		t.Fatal("the original error must stay reachable as the cause")
	}
}

func TestAuthzStorageFailureMapsToUnavailable(t *testing.T) {
	authorizer := authz.AuthorizerFunc(func(context.Context, security.Principal, operation.Operation, any) (authz.Decision, error) {
		return authz.Decision{}, kerrors.New(503, "PERMISSIONS_UNAVAILABLE", "unavailable")
	})
	mw, err := authz.MiddlewareWithErrorMapper(authorizer, func(error) *kerrors.Error {
		return kerrors.Unavailable("PERMISSIONS_UNAVAILABLE", "unavailable")
	})
	if err != nil {
		t.Fatalf("MiddlewareWithErrorMapper: %v", err)
	}

	handlerErr := runAuthz(authzContext(t), t, mw)
	if code := kerrors.Code(handlerErr); code != 503 {
		t.Fatalf("Code = %d, want 503", code)
	}
}

func TestAuthzUnknownFailureStaysInternal(t *testing.T) {
	// 未知异常即使配置了 mapper，返回 nil 也必须安全地变成 500。
	authorizer := authz.AuthorizerFunc(func(context.Context, security.Principal, operation.Operation, any) (authz.Decision, error) {
		return authz.Decision{}, errors.New("unexpected")
	})
	mw, err := authz.MiddlewareWithErrorMapper(authorizer, func(error) *kerrors.Error { return nil })
	if err != nil {
		t.Fatalf("MiddlewareWithErrorMapper: %v", err)
	}

	handlerErr := runAuthz(authzContext(t), t, mw)
	if handlerErr == nil {
		t.Fatal("an authorizer failure must reject the request")
	}
	if code := kerrors.Code(handlerErr); code != 500 {
		t.Fatalf("Code = %d, want 500", code)
	}
	if !kerrors.IsReason(handlerErr, authz.FailureReason) {
		t.Fatalf("Reason = %q, want %q", kerrors.Reason(handlerErr), authz.FailureReason)
	}
}

func TestAuthzDeniedStaysForbidden(t *testing.T) {
	// 正常拒绝决策不经过 mapper。
	authorizer := authz.AuthorizerFunc(func(context.Context, security.Principal, operation.Operation, any) (authz.Decision, error) {
		return authz.Decision{Allowed: false}, nil
	})
	mw, err := authz.MiddlewareWithErrorMapper(authorizer, func(error) *kerrors.Error {
		t.Error("mapper must not run when the authorizer returns a decision")
		return kerrors.Unavailable("WRONG", "wrong")
	})
	if err != nil {
		t.Fatalf("MiddlewareWithErrorMapper: %v", err)
	}

	handlerErr := runAuthz(authzContext(t), t, mw)
	if code := kerrors.Code(handlerErr); code != authz.DeniedCode {
		t.Fatalf("Code = %d, want %d", code, authz.DeniedCode)
	}
}

func TestAuthzExecutionFailureDoesNotRunHandler(t *testing.T) {
	executed := false
	authorizer := authz.AuthorizerFunc(func(context.Context, security.Principal, operation.Operation, any) (authz.Decision, error) {
		return authz.Decision{}, errors.New("failure")
	})
	mw, err := authz.MiddlewareWithErrorMapper(authorizer, func(error) *kerrors.Error {
		return kerrors.InvalidArgument("BAD", "bad")
	})
	if err != nil {
		t.Fatalf("MiddlewareWithErrorMapper: %v", err)
	}

	handler := mw(func(context.Context, any) (any, error) {
		executed = true
		return "reached", nil
	})
	if _, handlerErr := handler(authzContext(t), nil); handlerErr == nil {
		t.Fatal("expected a rejection")
	}
	if executed {
		t.Fatal("the protected handler must not run after an authorizer failure")
	}
}

func TestAuthzMiddlewareWithoutMapperKeepsLegacyBehaviour(t *testing.T) {
	authorizer := authz.AuthorizerFunc(func(context.Context, security.Principal, operation.Operation, any) (authz.Decision, error) {
		return authz.Decision{}, errors.New("failure")
	})
	mw, err := authz.Middleware(authorizer)
	if err != nil {
		t.Fatalf("Middleware: %v", err)
	}

	handlerErr := runAuthz(authzContext(t), t, mw)
	if code := kerrors.Code(handlerErr); code != 500 {
		t.Fatalf("Code = %d, want legacy 500", code)
	}
	if !kerrors.IsReason(handlerErr, authz.FailureReason) {
		t.Fatalf("Reason = %q, want %q", kerrors.Reason(handlerErr), authz.FailureReason)
	}
}
