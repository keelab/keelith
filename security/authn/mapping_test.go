// [INPUT]: authn 中间件、凭据提取器与认证器。
// [OUTPUT]: 依赖故障可显式映射，凭据失败仍为 401。
// [POS]: 验证认证失败分类不再被统一压成 401。
// [PROTOCOL]: Update this header on change, then check AGENTS.md

package authn_test

import (
	"context"
	"errors"
	"testing"

	kerrors "github.com/keelab/keelith/errors"
	"github.com/keelab/keelith/middleware"
	"github.com/keelab/keelith/security"
	"github.com/keelab/keelith/security/authn"
)

// credentialExtractor 返回一个格式有效的凭据。
func credentialExtractor() authn.Extractor {
	return authn.ExtractorFunc(func(context.Context, any) (authn.Credential, error) {
		return authn.Credential{}, nil
	})
}

// storeFailure 模拟会话存储不可用。
func storeFailure() error {
	return kerrors.New(503, "IDENTITY_UNAVAILABLE", "unavailable")
}

// runMiddleware 执行中间件并返回其错误。
func runMiddleware(t *testing.T, mw middleware.Middleware) error {
	t.Helper()
	handler := mw(func(context.Context, any) (any, error) {
		return "reached", nil
	})
	response, err := handler(context.Background(), nil)
	if err == nil && response != "reached" {
		t.Fatalf("handler response = %v, want reached", response)
	}
	return err
}

func TestAuthnDependencyFailureIsMappable(t *testing.T) {
	authenticator := authn.AuthenticatorFunc(func(context.Context, authn.Credential) (security.Principal, error) {
		return security.Principal{}, storeFailure()
	})
	mw, err := authn.MiddlewareWithErrorMapper(credentialExtractor(), authenticator,
		func(error) *kerrors.Error {
			return kerrors.Unavailable("IDENTITY_UNAVAILABLE", "unavailable")
		})
	if err != nil {
		t.Fatalf("MiddlewareWithErrorMapper: %v", err)
	}

	handlerErr := runMiddleware(t, mw)
	if handlerErr == nil {
		t.Fatal("a dependency failure must still reject the request")
	}

	// 映射后的错误应是 503，且保留原始错误作为 Cause。
	if code := kerrors.Code(handlerErr); code != 503 {
		t.Fatalf("Code = %d, want 503", code)
	}
	if !errors.Is(handlerErr, storeFailure()) {
		t.Fatal("the original error must stay reachable as the cause")
	}
	if kerrors.Code(handlerErr) == authn.Code {
		t.Fatal("the mapped error must not be the default 401")
	}
}

func TestAuthnCredentialFailureStaysUnauthenticated(t *testing.T) {
	// 凭据提取失败不经过 mapper。
	extractor := authn.ExtractorFunc(func(context.Context, any) (authn.Credential, error) {
		return authn.Credential{}, errors.New("missing token")
	})
	authenticator := authn.AuthenticatorFunc(func(context.Context, authn.Credential) (security.Principal, error) {
		return security.Principal{}, nil
	})
	mw, err := authn.MiddlewareWithErrorMapper(extractor, authenticator,
		func(error) *kerrors.Error {
			t.Error("mapper must not be called for credential extraction failures")
			return kerrors.Unavailable("WRONG", "wrong")
		})
	if err != nil {
		t.Fatalf("MiddlewareWithErrorMapper: %v", err)
	}

	handlerErr := runMiddleware(t, mw)
	if handlerErr == nil {
		t.Fatal("missing credentials must reject the request")
	}
	if code := kerrors.Code(handlerErr); code != authn.Code {
		t.Fatalf("Code = %d, want %d", code, authn.Code)
	}
}

func TestAuthnMapperReturningNilKeepsDefault(t *testing.T) {
	authenticator := authn.AuthenticatorFunc(func(context.Context, authn.Credential) (security.Principal, error) {
		return security.Principal{}, storeFailure()
	})
	mw, err := authn.MiddlewareWithErrorMapper(credentialExtractor(), authenticator,
		func(error) *kerrors.Error { return nil })
	if err != nil {
		t.Fatalf("MiddlewareWithErrorMapper: %v", err)
	}

	handlerErr := runMiddleware(t, mw)
	if handlerErr == nil {
		t.Fatal("a dependency failure must still reject the request")
	}
	// 返回 nil 表示沿用默认拒绝，mapper 不能放行请求。
	if code := kerrors.Code(handlerErr); code != authn.Code {
		t.Fatalf("Code = %d, want default %d", code, authn.Code)
	}
}

func TestAuthnMiddlewareWithoutMapperKeepsLegacyBehaviour(t *testing.T) {
	authenticator := authn.AuthenticatorFunc(func(context.Context, authn.Credential) (security.Principal, error) {
		return security.Principal{}, storeFailure()
	})
	mw, err := authn.Middleware(credentialExtractor(), authenticator)
	if err != nil {
		t.Fatalf("Middleware: %v", err)
	}

	handlerErr := runMiddleware(t, mw)
	if code := kerrors.Code(handlerErr); code != authn.Code {
		t.Fatalf("Code = %d, want legacy %d", code, authn.Code)
	}
}

func TestAuthnSuccessPassesPrincipal(t *testing.T) {
	principal, err := security.NewPrincipal(security.PrincipalSpec{Subject: "user-1"})
	if err != nil {
		t.Fatalf("NewPrincipal: %v", err)
	}
	authenticator := authn.AuthenticatorFunc(func(context.Context, authn.Credential) (security.Principal, error) {
		return principal, nil
	})
	mw, err := authn.MiddlewareWithErrorMapper(credentialExtractor(), authenticator,
		func(error) *kerrors.Error { return nil })
	if err != nil {
		t.Fatalf("MiddlewareWithErrorMapper: %v", err)
	}

	var seen security.Principal
	handler := mw(func(ctx context.Context, _ any) (any, error) {
		seen, _ = security.PrincipalFromContext(ctx)
		return "ok", nil
	})
	if _, handlerErr := handler(context.Background(), nil); handlerErr != nil {
		t.Fatalf("unexpected error: %v", handlerErr)
	}
	if seen.Subject() != "user-1" {
		t.Fatalf("Subject = %q, want user-1", seen.Subject())
	}
}
