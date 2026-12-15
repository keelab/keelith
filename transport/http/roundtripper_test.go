// [INPUT]: RoundTripper 适配器、SDK 风格客户端与出站中间件。
// [OUTPUT]: 观测生效、SDK 保留重试与关闭责任、不改变协议语义。
// [POS]: 验证第三方 SDK 可复用框架治理而不放弃控制权。
// [PROTOCOL]: Update this header on change, then check AGENTS.md

package http_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/keelab/keelith/middleware"
	"github.com/keelab/keelith/operation"
	khttp "github.com/keelab/keelith/transport/http"
)

// countingEntry 记录中间件被调用的次数，模拟追踪/指标。
func countingEntry(hits *atomic.Int32) middleware.Entry {
	return middleware.Entry{
		Name: "count",
		Middleware: func(next middleware.Handler) middleware.Handler {
			return func(ctx context.Context, request any) (any, error) {
				hits.Add(1)
				return next(ctx, request)
			}
		},
	}
}

// sdkTarget 构造 SDK 出站使用的稳定 Operation。
func sdkTarget(t *testing.T) operation.Operation {
	t.Helper()
	target, err := operation.New("http", "sdk", "call", operation.KindUnary)
	if err != nil {
		t.Fatalf("operation.New: %v", err)
	}
	return target
}

func TestRoundTripperObservesTransfer(t *testing.T) {
	// 中间件必须真的运行在传输链上。
	var hits atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	}))
	defer server.Close()

	client, err := khttp.NewSDKClient(&http.Client{}, sdkTarget(t), countingEntry(&hits))
	if err != nil {
		t.Fatalf("NewSDKClient: %v", err)
	}
	request, err := http.NewRequestWithContext(context.Background(), http.MethodGet, server.URL, nil)
	if err != nil {
		t.Fatalf("NewRequestWithContext: %v", err)
	}
	response, err := client.Do(request)
	if err != nil {
		t.Fatalf("Do: %v", err)
	}
	defer func() { _ = response.Body.Close() }()

	if hits.Load() != 1 {
		t.Fatalf("middleware ran %d times, want 1", hits.Load())
	}
	body, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if string(body) != "ok" {
		t.Fatalf("body = %q, want ok", body)
	}
}

func TestRoundTripperKeepsErrorStatus(t *testing.T) {
	// 4xx/5xx 仍是正常响应，必须由 SDK 判断，不能变成传输错误。
	var hits atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"error":"missing"}`))
	}))
	defer server.Close()

	client, err := khttp.NewSDKClient(&http.Client{}, sdkTarget(t), countingEntry(&hits))
	if err != nil {
		t.Fatalf("NewSDKClient: %v", err)
	}
	request, err := http.NewRequestWithContext(context.Background(), http.MethodGet, server.URL, nil)
	if err != nil {
		t.Fatalf("NewRequestWithContext: %v", err)
	}
	response, err := client.Do(request)
	if err != nil {
		t.Fatalf("a 404 must surface as a response, not an error: %v", err)
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != http.StatusNotFound {
		t.Fatalf("status = %d, want 404", response.StatusCode)
	}
	body, _ := io.ReadAll(response.Body)
	if !strings.Contains(string(body), "missing") {
		t.Fatalf("body = %q, want the original error payload", body)
	}
}

func TestRoundTripperDoesNotRetry(t *testing.T) {
	// 适配器不重放请求。
	var hits atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer server.Close()

	client, err := khttp.NewSDKClient(&http.Client{}, sdkTarget(t), countingEntry(&atomic.Int32{}))
	if err != nil {
		t.Fatalf("NewSDKClient: %v", err)
	}
	request, err := http.NewRequestWithContext(context.Background(), http.MethodGet, server.URL, nil)
	if err != nil {
		t.Fatalf("NewRequestWithContext: %v", err)
	}
	response, err := client.Do(request)
	if err != nil {
		t.Fatalf("Do: %v", err)
	}
	defer func() { _ = response.Body.Close() }()
	if got := hits.Load(); got != 1 {
		t.Fatalf("server saw %d requests, want exactly 1", got)
	}
}

func TestRoundTripperPropagatesCancellation(t *testing.T) {
	// 取消必须传播到传输层。
	server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-context.Background().Done():
		}
	}))
	defer server.Close()

	client, err := khttp.NewSDKClient(&http.Client{}, sdkTarget(t), countingEntry(&atomic.Int32{}))
	if err != nil {
		t.Fatalf("NewSDKClient: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL, nil)
	if err != nil {
		t.Fatalf("NewRequestWithContext: %v", err)
	}
	cancel()

	_, err = client.Do(request)
	if err == nil {
		t.Fatal("expected the cancelled request to fail")
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v, want context.Canceled", err)
	}
}

func TestRoundTripperPreservesRequestHeaders(t *testing.T) {
	// 签名头等 SDK 自有请求头必须原样送达。
	var seen atomic.Value
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen.Store(r.Header.Get("Authorization"))
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	client, err := khttp.NewSDKClient(&http.Client{}, sdkTarget(t), countingEntry(&atomic.Int32{}))
	if err != nil {
		t.Fatalf("NewSDKClient: %v", err)
	}
	request, err := http.NewRequestWithContext(context.Background(), http.MethodGet, server.URL, nil)
	if err != nil {
		t.Fatalf("NewRequestWithContext: %v", err)
	}
	request.Header.Set("Authorization", "Bearer signed")

	response, err := client.Do(request)
	if err != nil {
		t.Fatalf("Do: %v", err)
	}
	defer func() { _ = response.Body.Close() }()
	if got, _ := seen.Load().(string); got != "Bearer signed" {
		t.Fatalf("Authorization = %q, want it preserved", got)
	}
}

func TestRoundTripperRejectsInvalidArguments(t *testing.T) {
	// 基础 RoundTripper 缺失或操作传输不匹配时构建失败。
	if _, err := khttp.NewRoundTripper(nil, sdkTarget(t)); err == nil {
		t.Error("a nil base round tripper must be rejected")
	}
	grpcTarget, err := operation.New("grpc", "svc", "call", operation.KindUnary)
	if err != nil {
		t.Fatalf("operation.New: %v", err)
	}
	if _, err := khttp.NewRoundTripper(http.DefaultTransport, grpcTarget); err == nil {
		t.Error("a non-http operation must be rejected")
	}
	if _, err := khttp.NewSDKClient(nil, sdkTarget(t)); err == nil {
		t.Error("a nil http client must be rejected")
	}
}

func TestRoundTripperWithoutEntriesReturnsBase(t *testing.T) {
	// 没有中间件时直接使用原 RoundTripper，不额外包装。
	base := http.DefaultTransport
	wrapped, err := khttp.NewRoundTripper(base, sdkTarget(t))
	if err != nil {
		t.Fatalf("NewRoundTripper: %v", err)
	}
	if wrapped != base {
		t.Fatal("without entries the base round tripper must be returned unchanged")
	}
}
