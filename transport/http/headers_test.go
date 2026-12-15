// [INPUT]: 服务端响应头策略、路由与错误编码器。
// [OUTPUT]: 公共响应头覆盖成功与全部拒绝路径，显式写入优先。
// [POS]: 验证会话类安全头不会因错误路径丢失。
// [PROTOCOL]: Update this header on change, then check AGENTS.md

package http_test

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/keelab/keelith"
	kerrors "github.com/keelab/keelith/errors"
	"github.com/keelab/keelith/operation"
	khttp "github.com/keelab/keelith/transport/http"
)

// sessionHeaders 是会话接口典型的公共响应头。
func sessionHeaders() http.Header {
	return http.Header{
		"Cache-Control":   {"no-store"},
		"Referrer-Policy": {"no-referrer"},
	}
}

func TestResponseHeadersOnSuccess(t *testing.T) {
	router, err := khttp.NewRouter()
	if err != nil {
		t.Fatalf("NewRouter: %v", err)
	}
	if handleErr := router.Handle(http.MethodGet, "/ok", testOperation(t), noopDecoder,
		func(context.Context, any) (any, error) { return "ok", nil },
		khttp.EncodeJSON,
	); handleErr != nil {
		t.Fatalf("Handle: %v", handleErr)
	}
	server, err := khttp.NewServer(router, khttp.WithResponseHeaders(sessionHeaders()))
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}

	recorder := httptest.NewRecorder()
	server.Handler().ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/ok", nil))
	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", recorder.Code)
	}
	if got := recorder.Header().Get("Cache-Control"); got != "no-store" {
		t.Fatalf("Cache-Control = %q, want no-store", got)
	}
}

func TestResponseHeadersOnFrameworkErrors(t *testing.T) {
	// 404 与 405 由框架生成，也必须带上公共响应头。
	router, err := khttp.NewRouter()
	if err != nil {
		t.Fatalf("NewRouter: %v", err)
	}
	server, err := khttp.NewServer(router, khttp.WithResponseHeaders(sessionHeaders()))
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}

	for _, method := range []string{http.MethodGet, http.MethodPost} {
		recorder := httptest.NewRecorder()
		server.Handler().ServeHTTP(recorder, httptest.NewRequest(method, "/missing", nil))
		if recorder.Code != http.StatusNotFound {
			t.Fatalf("%s status = %d, want 404", method, recorder.Code)
		}
		if got := recorder.Header().Get("Referrer-Policy"); got != "no-referrer" {
			t.Fatalf("%s Referrer-Policy = %q, want no-referrer", method, got)
		}
	}
}

func TestExplicitRouteHeaderWins(t *testing.T) {
	// 路由显式设置的同名头优先于默认值。
	router, err := khttp.NewRouter()
	if err != nil {
		t.Fatalf("NewRouter: %v", err)
	}
	server, err := khttp.NewServer(router, khttp.WithResponseHeaders(sessionHeaders()),
		khttp.WithHandlerWrapper(func(next http.Handler) (http.Handler, error) {
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Cache-Control", "private")
				next.ServeHTTP(w, r)
			}), nil
		}))
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}

	recorder := httptest.NewRecorder()
	server.Handler().ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/", nil))
	if got := recorder.Header().Get("Cache-Control"); got != "private" {
		t.Fatalf("Cache-Control = %q, want the explicit private", got)
	}
}

func TestResponseHeadersRejectInvalidInput(t *testing.T) {
	for name, headers := range map[string]http.Header{
		"crlf in value": {"X-Test": {"a\r\nInjected: 1"}},
		"bad name":      {"Bad Name": {"v"}},
		"empty name":    {"": {"v"}},
		"control char":  {"X-Test": {"a\x00b"}},
	} {
		router, routerErr := khttp.NewRouter()
		if routerErr != nil {
			t.Fatalf("%s: NewRouter: %v", name, routerErr)
		}
		if _, err := khttp.NewServer(router, khttp.WithResponseHeaders(headers)); err == nil {
			t.Errorf("%s: invalid header must be rejected", name)
		}
	}
}

func TestResponseHeadersAbsentByDefault(t *testing.T) {
	// 默认不注入任何业务响应头。
	router, err := khttp.NewRouter()
	if err != nil {
		t.Fatalf("NewRouter: %v", err)
	}
	server, err := khttp.NewServer(router)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}

	recorder := httptest.NewRecorder()
	server.Handler().ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/", nil))
	if recorder.Header().Get("Cache-Control") != "" {
		t.Fatal("no response header policy must be injected by default")
	}
}

func TestResponseHeadersAreSnapshotted(t *testing.T) {
	// 构造后修改调用方的 Header 不应影响已构建的服务端。
	headers := sessionHeaders()
	router, err := khttp.NewRouter()
	if err != nil {
		t.Fatalf("NewRouter: %v", err)
	}
	server, err := khttp.NewServer(router, khttp.WithResponseHeaders(headers))
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	headers.Set("Cache-Control", "changed")

	recorder := httptest.NewRecorder()
	server.Handler().ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/", nil))
	if got := recorder.Header().Get("Cache-Control"); strings.Contains(got, "changed") {
		t.Fatalf("Cache-Control = %q, mutating the caller header must not leak", got)
	}
}

// testOperation 构造 HTTP 传输的稳定 Operation。
func testOperation(t *testing.T) operation.Operation {
	t.Helper()
	target, err := operation.New("http", "test", "read", operation.KindUnary)
	if err != nil {
		t.Fatalf("operation.New: %v", err)
	}
	return target
}

// noopDecoder 用于无请求体的路由。
func noopDecoder(*http.Request) (any, error) { return nil, nil }

func TestResponseHeadersThroughRuntime(t *testing.T) {
	// 经运行时装配时，公共响应头同样覆盖认证拒绝与服务不可用。
	app, err := keelith.New(
		keelith.WithHTTP("127.0.0.1:0"),
		keelith.WithOutput(io.Discard),
		keelith.WithHTTPServerOptions(khttp.WithResponseHeaders(sessionHeaders())),
		keelith.WithHTTPRouterOptions(khttp.WithPublicErrorsOnly()),
		keelith.WithRoute("GET", "/login", func(context.Context, *http.Request) (any, error) {
			return nil, kerrors.Unauthenticated("LOGIN", "login required", kerrors.WithPublic())
		}),
		keelith.WithRoute("GET", "/down", func(context.Context, *http.Request) (any, error) {
			return nil, kerrors.Unavailable("STORE", "unavailable", kerrors.WithPublic())
		}),
	)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() {
		if closeErr := app.Close(context.Background()); closeErr != nil {
			t.Errorf("Close: %v", closeErr)
		}
	})

	for path, want := range map[string]int{
		"/login": http.StatusUnauthorized,
		"/down":  http.StatusServiceUnavailable,
	} {
		recorder := httptest.NewRecorder()
		app.HTTPServer().Handler().ServeHTTP(
			recorder, httptest.NewRequest(http.MethodGet, path, nil))
		if recorder.Code != want {
			t.Fatalf("%s status = %d, want %d", path, recorder.Code, want)
		}
		if got := recorder.Header().Get("Cache-Control"); got != "no-store" {
			t.Fatalf("%s Cache-Control = %q, want no-store", path, got)
		}
		if got := recorder.Header().Get("Referrer-Policy"); got != "no-referrer" {
			t.Fatalf("%s Referrer-Policy = %q, want no-referrer", path, got)
		}
	}
}
