// [INPUT]: 客户端简化超时配置、固定端点与 timeout 中间件。
// [OUTPUT]: 超时生效、最短值取值、不修改共享客户端与不隐式重试。
// [POS]: 验证固定端点无需自建策略链即可限制调用时长。
// [PROTOCOL]: Update this header on change, then check AGENTS.md

package http_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/keelab/keelith/middleware"
	khttp "github.com/keelab/keelith/transport/http"
)

func TestClientTimeoutLimitsCall(t *testing.T) {
	// 服务端故意慢于超时，调用必须被限时终止。
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-time.After(2 * time.Second):
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	client, err := khttp.NewClient(server.Client(), khttp.WithClientTimeout(50*time.Millisecond))
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	request, err := http.NewRequestWithContext(context.Background(), http.MethodGet, server.URL, nil)
	if err != nil {
		t.Fatalf("NewRequestWithContext: %v", err)
	}

	started := time.Now()
	_, invokeErr := khttp.Invoke(context.Background(), client, testOperation(t), khttp.ClientCall[string]{
		Request: request,
		Decode:  func(context.Context, *http.Response) (string, error) { return "", nil },
	})
	if invokeErr == nil {
		t.Fatal("expected the slow call to fail")
	}
	if elapsed := time.Since(started); elapsed > time.Second {
		t.Fatalf("call took %v, the timeout was not applied", elapsed)
	}
}

func TestClientTimeoutDoesNotMutateSharedClient(t *testing.T) {
	// 简化超时不得改动调用方传入的 http.Client。
	shared := &http.Client{Timeout: 10 * time.Second}
	if _, err := khttp.NewClient(shared, khttp.WithClientTimeout(2*time.Second)); err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	if shared.Timeout != 10*time.Second {
		t.Fatalf("shared client timeout = %v, want it untouched", shared.Timeout)
	}
}

func TestClientTimeoutRejectsSecondConfiguration(t *testing.T) {
	// 重复配置会导致双计时器，必须报错。
	if _, err := khttp.NewClient(&http.Client{},
		khttp.WithClientTimeout(time.Second),
		khttp.WithClientTimeout(time.Second),
	); err == nil {
		t.Fatal("configuring the timeout twice must fail")
	}
}

func TestClientTimeoutRejectsNonPositive(t *testing.T) {
	for _, d := range []time.Duration{0, -time.Second} {
		if _, err := khttp.NewClient(&http.Client{}, khttp.WithClientTimeout(d)); err == nil {
			t.Errorf("WithClientTimeout(%v) must be rejected", d)
		}
	}
}

func TestClientTimeoutConflictsWithCustomBundle(t *testing.T) {
	// 简化选项与自定义治理链不能叠加。
	if _, err := khttp.NewClient(&http.Client{},
		khttp.WithClientTimeout(time.Second),
		khttp.WithClientMiddleware(emptyBundle(t)),
	); err == nil {
		t.Fatal("a custom middleware bundle must conflict with the simple timeout")
	}
}

func TestClientTimeoutDoesNotRetry(t *testing.T) {
	// 简化超时不隐式重试：请求只到达一次。
	var hits atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer server.Close()

	client, err := khttp.NewClient(server.Client(), khttp.WithClientTimeout(2*time.Second))
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	request, err := http.NewRequestWithContext(context.Background(), http.MethodGet, server.URL, nil)
	if err != nil {
		t.Fatalf("NewRequestWithContext: %v", err)
	}
	_, invokeErr := khttp.Invoke(context.Background(), client, testOperation(t), khttp.ClientCall[string]{
		Request: request,
		Decode:  func(context.Context, *http.Response) (string, error) { return "", nil },
	})
	if invokeErr == nil {
		t.Fatal("expected the 503 to surface")
	}
	if got := hits.Load(); got != 1 {
		t.Fatalf("server saw %d requests, want exactly 1", got)
	}
}

func TestShorterCallerDeadlineWins(t *testing.T) {
	// 调用方更短的期限优先，超时中间件不得延长它。
	server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-time.After(2 * time.Second):
		}
	}))
	defer server.Close()

	client, err := khttp.NewClient(server.Client(), khttp.WithClientTimeout(10*time.Second))
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	callerCtx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	request, err := http.NewRequestWithContext(callerCtx, http.MethodGet, server.URL, nil)
	if err != nil {
		t.Fatalf("NewRequestWithContext: %v", err)
	}

	started := time.Now()
	_, invokeErr := khttp.Invoke(callerCtx, client, testOperation(t), khttp.ClientCall[string]{
		Request: request,
		Decode:  func(context.Context, *http.Response) (string, error) { return "", nil },
	})
	if invokeErr == nil {
		t.Fatal("expected the call to be cancelled")
	}
	if elapsed := time.Since(started); elapsed > time.Second {
		t.Fatalf("call took %v, the caller deadline must win", elapsed)
	}
	if !errors.Is(invokeErr, context.DeadlineExceeded) && !errors.Is(invokeErr, context.Canceled) {
		t.Fatalf("error = %v, want a context error", invokeErr)
	}
}

// emptyBundle 构造一个只含透传中间件的治理链。
func emptyBundle(t *testing.T) *middleware.Bundle {
	t.Helper()
	bundle, err := middleware.NewBundle(middleware.Entry{
		Name: "noop",
		Middleware: func(next middleware.Handler) middleware.Handler {
			return next
		},
	})
	if err != nil {
		t.Fatalf("NewBundle: %v", err)
	}
	return bundle
}
