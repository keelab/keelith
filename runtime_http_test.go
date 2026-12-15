// [INPUT]: 运行时 facade 与 HTTP 监听器/路由选项。
// [OUTPUT]: 选项透传、运行时配置优先与构建期冲突报错。
// [POS]: 验证快捷入口无需手工组装 Router 即可配置传输。
// [PROTOCOL]: Update this header on change, then check AGENTS.md

package keelith_test

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/keelab/keelith"
	khttp "github.com/keelab/keelith/transport/http"
)

// newTestApp 构建一个监听随机端口的应用并在测试结束时关闭。
func newTestApp(t *testing.T, options ...keelith.Option) *keelith.Application {
	t.Helper()
	app, err := keelith.New(options...)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() {
		if closeErr := app.Close(context.Background()); closeErr != nil {
			t.Errorf("Close: %v", closeErr)
		}
	})
	return app
}

func TestRuntimeAcceptsServerAndRouterOptions(t *testing.T) {
	// 只为了设置 Wrapper 和请求上限，不必手工组装 Router。
	wrapped := false
	app := newTestApp(t,
		keelith.WithHTTP("127.0.0.1:0"),
		keelith.WithOutput(io.Discard),
		keelith.WithHTTPServerOptions(
			khttp.WithMaxRequestBodyBytes(4),
			khttp.WithHandlerWrapper(func(next http.Handler) (http.Handler, error) {
				wrapped = true
				return next, nil
			}),
		),
		keelith.WithHTTPRouterOptions(khttp.WithErrorMetadata("request")),
		keelith.WithRoute("GET", "/ping", func(context.Context, *http.Request) (any, error) {
			return "pong", nil
		}),
	)

	recorder := httptest.NewRecorder()
	app.HTTPServer().Handler().ServeHTTP(
		recorder, httptest.NewRequest(http.MethodGet, "/ping", nil))
	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", recorder.Code)
	}
	if !wrapped {
		t.Fatal("WithHandlerWrapper passed through the runtime must be applied")
	}
}

func TestRuntimeKeepsListenerConfiguration(t *testing.T) {
	// 地址、名称由运行时决定，调用方选项不能覆盖，否则健康检查与监听会错位。
	app := newTestApp(t,
		keelith.WithHTTP("127.0.0.1:0"),
		keelith.WithName("svc"),
		keelith.WithOutput(io.Discard),
		keelith.WithHTTPServerOptions(khttp.WithAddress("127.0.0.1:1")),
		keelith.WithRoute("GET", "/ping", func(context.Context, *http.Request) (any, error) {
			return "pong", nil
		}),
	)

	names := strings.Join(app.Describe().Servers, ",")
	if names == "" {
		t.Fatal("expected at least one server")
	}
	if !strings.Contains(names, "svc-http") {
		t.Fatalf("server name = %v, want the runtime-assigned svc-http", names)
	}
}

func TestRuntimeRejectsHTTPOptionsWithoutListener(t *testing.T) {
	// 传输选项没有 HTTP 监听器可用时应在构建期失败，而不是被静默忽略。
	_, err := keelith.New(
		keelith.WithHTTPRouterOptions(khttp.WithErrorMetadata("request")),
		keelith.WithRoute("GET", "/ping", func(context.Context, *http.Request) (any, error) {
			return "pong", nil
		}),
	)
	if err == nil {
		t.Fatal("HTTP options without an HTTP listener must fail at build time")
	}
	if !strings.Contains(err.Error(), "HTTP options require an HTTP listener") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestRuntimeAppliesRequestLimit(t *testing.T) {
	// 证明服务端选项真的传到了监听器：超限请求被拒绝为 413。
	app := newTestApp(t,
		keelith.WithHTTP("127.0.0.1:0"),
		keelith.WithOutput(io.Discard),
		keelith.WithHTTPServerOptions(khttp.WithMaxRequestBodyBytes(4)),
		keelith.WithRoute("POST", "/echo", func(_ context.Context, request *http.Request) (any, error) {
			body, err := io.ReadAll(request.Body)
			if err != nil {
				return nil, err
			}
			return string(body), nil
		}),
	)

	recorder := httptest.NewRecorder()
	app.HTTPServer().Handler().ServeHTTP(
		recorder, httptest.NewRequest(http.MethodPost, "/echo", strings.NewReader("too long body")))
	if recorder.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("status = %d, want 413", recorder.Code)
	}
}
