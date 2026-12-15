// [INPUT]: 出站客户端、模拟远端错误响应与状态读取。
// [OUTPUT]: 远端 HTTP 状态与业务码相互独立可取。
// [POS]: 验证上游故障分类不再因业务码非零而丢失状态。
// [PROTOCOL]: Update this header on change, then check AGENTS.md

package http_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	kerrors "github.com/keelab/keelith/errors"
	khttp "github.com/keelab/keelith/transport/http"
)

// newStatusClient 构建一个指向固定响应的客户端及其地址。
func newStatusClient(t *testing.T, status int, body string, options ...khttp.ClientOption) (*khttp.Client, string) {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(server.Close)
	client, err := khttp.NewClient(server.Client(), options...)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	return client, server.URL
}

// invokeStatus 发起一次调用并返回错误。
func invokeStatus(t *testing.T, client *khttp.Client, url string) error {
	t.Helper()
	request, err := http.NewRequestWithContext(t.Context(), http.MethodGet, url, nil)
	if err != nil {
		t.Fatalf("NewRequestWithContext: %v", err)
	}
	_, invokeErr := khttp.Invoke(t.Context(), client, testOperation(t), khttp.ClientCall[string]{
		Request: request,
		Decode:  func(context.Context, *http.Response) (string, error) { return "", nil },
	})
	return invokeErr
}

func TestStatusCodeWithNonZeroBusinessCode(t *testing.T) {
	// 远端返回 HTTP 401，但正文业务码是 10086。
	client, url := newStatusClient(t, http.StatusUnauthorized,
		`{"code":10086,"reason":"TOKEN_EXPIRED","message":"expired"}`)

	err := invokeStatus(t, client, url)
	if err == nil {
		t.Fatal("expected an error")
	}
	if got := khttp.StatusCode(err); got != http.StatusUnauthorized {
		t.Fatalf("StatusCode = %d, want 401", got)
	}
	// 业务码必须独立保留。
	if got := kerrors.Code(err); got != 10086 {
		t.Fatalf("Code = %d, want 10086", got)
	}
	if kerrors.Reason(err) != "TOKEN_EXPIRED" {
		t.Fatalf("Reason = %q, want TOKEN_EXPIRED", kerrors.Reason(err))
	}
	// 原有错误链行为不变。
	var frameworkErr *kerrors.Error
	if !errors.As(err, &frameworkErr) {
		t.Fatal("errors.As must still reach the framework error")
	}
}

func TestStatusCodeWithoutCodeInBody(t *testing.T) {
	// 没有 code 字段时状态仍然可读。
	client, url := newStatusClient(t, http.StatusServiceUnavailable,
		`{"reason":"UNAVAILABLE","message":"down"}`)

	err := invokeStatus(t, client, url)
	if got := khttp.StatusCode(err); got != http.StatusServiceUnavailable {
		t.Fatalf("StatusCode = %d, want 503", got)
	}
	if got := kerrors.Code(err); got != http.StatusServiceUnavailable {
		t.Fatalf("Code = %d, want the backfilled 503", got)
	}
}

func TestStatusCodeOnNonJSONError(t *testing.T) {
	// 非 JSON 错误响应也必须能读取真实状态。
	client, url := newStatusClient(t, http.StatusBadGateway, "<html>bad gateway</html>")

	err := invokeStatus(t, client, url)
	if got := khttp.StatusCode(err); got != http.StatusBadGateway {
		t.Fatalf("StatusCode = %d, want 502", got)
	}
	if got := kerrors.Code(err); got != http.StatusBadGateway {
		t.Fatalf("Code = %d, want 502", got)
	}
}

func TestStatusCodeOnCustomDecoder(t *testing.T) {
	// 自定义解码器的错误同样携带状态。
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusForbidden)
	}))
	defer server.Close()
	client, err := khttp.NewClient(server.Client())
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	request, err := http.NewRequestWithContext(t.Context(), http.MethodGet, server.URL, nil)
	if err != nil {
		t.Fatalf("NewRequestWithContext: %v", err)
	}

	_, invokeErr := khttp.Invoke(t.Context(), client, testOperation(t), khttp.ClientCall[string]{
		Request: request,
		Decode:  func(context.Context, *http.Response) (string, error) { return "", nil },
		DecodeError: func(context.Context, *http.Response) error {
			return errors.New("vendor failure")
		},
	})
	if got := khttp.StatusCode(invokeErr); got != http.StatusForbidden {
		t.Fatalf("StatusCode = %d, want 403", got)
	}
}

func TestStatusCodeZeroWithoutResponse(t *testing.T) {
	// 没有响应来源的错误返回零，不影响调用方判断。
	if got := khttp.StatusCode(errors.New("local")); got != 0 {
		t.Fatalf("StatusCode = %d, want 0", got)
	}
	if got := khttp.StatusCode(nil); got != 0 {
		t.Fatalf("StatusCode(nil) = %d, want 0", got)
	}
	if got := khttp.StatusCode(kerrors.NotFound("X", "x")); got != 0 {
		t.Fatalf("StatusCode = %d, want 0 for a local framework error", got)
	}
}

func TestStatusCodeDoesNotMaskBodyLimit(t *testing.T) {
	// 超限响应返回大小错误，同时保留状态。
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Length", "100000")
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(strings.Repeat("x", 100000)))
	}))
	defer server.Close()
	client, err := khttp.NewClient(server.Client(), khttp.WithClientMaxResponseBytes(16))
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}

	invokeErr := invokeStatus(t, client, server.URL)
	if !errors.Is(invokeErr, khttp.ErrResponseTooLarge) {
		t.Fatalf("error = %v, want ErrResponseTooLarge", invokeErr)
	}
	if got := khttp.StatusCode(invokeErr); got != http.StatusInternalServerError {
		t.Fatalf("StatusCode = %d, want 500", got)
	}
}
