// [INPUT]: 204 与重定向 Encoder、路由与响应记录器。
// [OUTPUT]: 空响应不写正文，重定向设置 Location 并保留 Cookie。
// [POS]: 验证无需自定义 Encoder 即可表达空响应与跳转语义。
// [PROTOCOL]: Update this header on change, then check AGENTS.md

package http_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	khttp "github.com/keelab/keelith/transport/http"
)

func TestEncodeNoContentWritesNoBody(t *testing.T) {
	recorder := httptest.NewRecorder()
	if err := khttp.EncodeNoContent(context.Background(), recorder, "ignored payload"); err != nil {
		t.Fatalf("EncodeNoContent: %v", err)
	}
	if recorder.Code != http.StatusNoContent {
		t.Fatalf("status = %d, want 204", recorder.Code)
	}
	if recorder.Body.Len() != 0 {
		t.Fatalf("body = %q, want empty", recorder.Body.String())
	}
}

func TestEncodeRedirectSetsLocation(t *testing.T) {
	for _, status := range []int{301, 302, 303, 307, 308} {
		recorder := httptest.NewRecorder()
		// 调用方设置的 Cookie 必须保留。
		recorder.Header().Set("Set-Cookie", "session=abc; HttpOnly")
		if err := khttp.EncodeRedirect(status)(context.Background(), recorder, "/next"); err != nil {
			t.Fatalf("EncodeRedirect(%d): %v", status, err)
		}
		if recorder.Code != status {
			t.Fatalf("status = %d, want %d", recorder.Code, status)
		}
		if got := recorder.Header().Get("Location"); got != "/next" {
			t.Fatalf("Location = %q, want /next", got)
		}
		if got := recorder.Header().Get("Set-Cookie"); got != "session=abc; HttpOnly" {
			t.Fatalf("Set-Cookie = %q, want it preserved", got)
		}
		if recorder.Body.Len() != 0 {
			t.Fatalf("body = %q, want empty", recorder.Body.String())
		}
	}
}

func TestEncodeRedirectRejectsInvalidStatus(t *testing.T) {
	for _, status := range []int{200, 300, 304, 400, 0, -1} {
		recorder := httptest.NewRecorder()
		if err := khttp.EncodeRedirect(status)(context.Background(), recorder, "/next"); err == nil {
			t.Errorf("EncodeRedirect(%d) must be rejected", status)
		}
	}
}

func TestEncodeRedirectRejectsInvalidLocation(t *testing.T) {
	for name, response := range map[string]any{
		"not a string":   42,
		"nil":            nil,
		"empty":          "",
		"whitespace":     "   ",
		"crlf injection": "/next\r\nX-Injected: 1",
		"newline":        "/next\nX-Injected: 1",
	} {
		recorder := httptest.NewRecorder()
		if err := khttp.EncodeRedirect(http.StatusFound)(context.Background(), recorder, response); err == nil {
			t.Errorf("%s: invalid location must be rejected", name)
		}
		if recorder.Header().Get("Location") != "" {
			t.Errorf("%s: no Location header must be written for invalid input", name)
		}
	}
}

func TestEncodersWorkAsRouteEncoders(t *testing.T) {
	// 两个 Encoder 可直接传给路由注册，无需额外适配。
	router, err := khttp.NewRouter()
	if err != nil {
		t.Fatalf("NewRouter: %v", err)
	}
	if handleErr := router.Handle(http.MethodDelete, "/session", testOperation(t), noopDecoder,
		func(context.Context, any) (any, error) { return "ignored", nil },
		khttp.EncodeNoContent,
	); handleErr != nil {
		t.Fatalf("Handle no content: %v", handleErr)
	}
	if handleErr := router.Handle(http.MethodGet, "/login", testOperation(t), noopDecoder,
		func(context.Context, any) (any, error) { return "/dashboard", nil },
		khttp.EncodeRedirect(http.StatusFound),
	); handleErr != nil {
		t.Fatalf("Handle redirect: %v", handleErr)
	}

	deleteRecorder := httptest.NewRecorder()
	router.ServeHTTP(deleteRecorder, httptest.NewRequest(http.MethodDelete, "/session", nil))
	if deleteRecorder.Code != http.StatusNoContent || deleteRecorder.Body.Len() != 0 {
		t.Fatalf("delete: %d %q", deleteRecorder.Code, deleteRecorder.Body.String())
	}

	loginRecorder := httptest.NewRecorder()
	router.ServeHTTP(loginRecorder, httptest.NewRequest(http.MethodGet, "/login", nil))
	if loginRecorder.Code != http.StatusFound {
		t.Fatalf("login status = %d, want 302", loginRecorder.Code)
	}
	if got := loginRecorder.Header().Get("Location"); got != "/dashboard" {
		t.Fatalf("Location = %q, want /dashboard", got)
	}
}

func TestExistingEncodersUnchanged(t *testing.T) {
	// 新增 Encoder 不影响既有 JSON 编码行为。
	recorder := httptest.NewRecorder()
	if err := khttp.EncodeJSON(context.Background(), recorder, map[string]string{"ok": "true"}); err != nil {
		t.Fatalf("EncodeJSON: %v", err)
	}
	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", recorder.Code)
	}
	if recorder.Header().Get("Content-Type") != "application/json; charset=utf-8" {
		t.Fatalf("Content-Type = %q", recorder.Header().Get("Content-Type"))
	}
}
