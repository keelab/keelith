// [INPUT]: 出站客户端 ClientCall、模拟服务端与错误解码器。
// [OUTPUT]: 自定义错误解码、nil 处理与正文关闭责任。
// [POS]: 验证非 Keelith 错误格式可由适配器自行解析。
// [PROTOCOL]: Update this header on change, then check AGENTS.md

package http_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	kerrors "github.com/keelab/keelith/errors"
	khttp "github.com/keelab/keelith/transport/http"
)

// oauthError 是供应商私有的错误格式，不遵循 Keelith ErrorEnvelope。
type oauthError struct {
	Error       string `json:"error"`
	Description string `json:"error_description"`
}

func TestDecodeErrorHandlesVendorFormat(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_ = json.NewEncoder(w).Encode(oauthError{
			Error:       "invalid_grant",
			Description: "token expired",
		})
	}))
	defer server.Close()

	client, err := khttp.NewClient(server.Client())
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	request, err := http.NewRequestWithContext(
		context.Background(), http.MethodPost, server.URL+"/token", strings.NewReader(""))
	if err != nil {
		t.Fatalf("NewRequestWithContext: %v", err)
	}

	var seen oauthError
	call := khttp.ClientCall[string]{
		Request: request,
		Decode: func(context.Context, *http.Response) (string, error) {
			t.Error("Decode must not run for an error response")
			return "", nil
		},
		DecodeError: func(_ context.Context, response *http.Response) error {
			if decodeErr := json.NewDecoder(response.Body).Decode(&seen); decodeErr != nil {
				return decodeErr
			}
			return kerrors.New(400, strings.ToUpper(seen.Error), seen.Description)
		},
	}

	_, invokeErr := khttp.Invoke(context.Background(), client, testOperation(t), call)
	if invokeErr == nil {
		t.Fatal("expected the vendor error to be returned")
	}
	if seen.Error != "invalid_grant" || seen.Description != "token expired" {
		t.Fatalf("vendor fields were not parsed: %+v", seen)
	}
	if kerrors.Reason(invokeErr) != "INVALID_GRANT" {
		t.Fatalf("Reason = %q, want INVALID_GRANT", kerrors.Reason(invokeErr))
	}
}

func TestDecodeErrorNilIsRejected(t *testing.T) {
	// 返回 nil 表示解码器没有产生错误，框架必须拒绝这种无效调用。
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer server.Close()

	client, err := khttp.NewClient(server.Client())
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	request, err := http.NewRequestWithContext(
		context.Background(), http.MethodGet, server.URL, nil)
	if err != nil {
		t.Fatalf("NewRequestWithContext: %v", err)
	}

	call := khttp.ClientCall[string]{
		Request:     request,
		Decode:      func(context.Context, *http.Response) (string, error) { return "", nil },
		DecodeError: func(context.Context, *http.Response) error { return nil },
	}
	_, invokeErr := khttp.Invoke(context.Background(), client, testOperation(t), call)
	if invokeErr == nil {
		t.Fatal("a nil DecodeError result must be rejected")
	}
	if !errors.Is(invokeErr, khttp.ErrInvalidCall) {
		t.Fatalf("error = %v, want ErrInvalidCall", invokeErr)
	}
}

func TestDecodeErrorOnlyRunsForErrorResponses(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("payload"))
	}))
	defer server.Close()

	client, err := khttp.NewClient(server.Client())
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	request, err := http.NewRequestWithContext(
		context.Background(), http.MethodGet, server.URL, nil)
	if err != nil {
		t.Fatalf("NewRequestWithContext: %v", err)
	}

	call := khttp.ClientCall[string]{
		Request: request,
		Decode: func(_ context.Context, response *http.Response) (string, error) {
			body, readErr := io.ReadAll(response.Body)
			return string(body), readErr
		},
		DecodeError: func(context.Context, *http.Response) error {
			t.Error("DecodeError must not run for a successful response")
			return nil
		},
	}

	result, invokeErr := khttp.Invoke(context.Background(), client, testOperation(t), call)
	if invokeErr != nil {
		t.Fatalf("unexpected error: %v", invokeErr)
	}
	if result != "payload" {
		t.Fatalf("result = %q, want payload", result)
	}
}

func TestDefaultDecodeErrorStillUsed(t *testing.T) {
	// 未提供自定义解码器时沿用 ErrorEnvelope 解析。
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"code":10001,"reason":"PROJECT_MISSING","message":"missing"}`))
	}))
	defer server.Close()

	client, err := khttp.NewClient(server.Client())
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	request, err := http.NewRequestWithContext(
		context.Background(), http.MethodGet, server.URL, nil)
	if err != nil {
		t.Fatalf("NewRequestWithContext: %v", err)
	}

	call := khttp.ClientCall[string]{
		Request: request,
		Decode:  func(context.Context, *http.Response) (string, error) { return "", nil },
	}
	_, invokeErr := khttp.Invoke(context.Background(), client, testOperation(t), call)
	if invokeErr == nil {
		t.Fatal("expected an error")
	}
	if kerrors.Code(invokeErr) != 10001 {
		t.Fatalf("Code = %d, want 10001", kerrors.Code(invokeErr))
	}
}

func TestDecodeErrorSeesBodyOnce(t *testing.T) {
	// 正文只能被消费一次；框架不重放请求也不重复解码。
	reads := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"error":"expired"}`))
	}))
	defer server.Close()

	client, err := khttp.NewClient(server.Client())
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	request, err := http.NewRequestWithContext(
		context.Background(), http.MethodGet, server.URL, nil)
	if err != nil {
		t.Fatalf("NewRequestWithContext: %v", err)
	}

	call := khttp.ClientCall[string]{
		Request: request,
		Decode:  func(context.Context, *http.Response) (string, error) { return "", nil },
		DecodeError: func(_ context.Context, response *http.Response) error {
			reads++
			body, readErr := io.ReadAll(response.Body)
			if readErr != nil {
				return readErr
			}
			if len(body) == 0 {
				t.Error("the error body must be readable")
			}
			return kerrors.Unauthenticated("TOKEN_EXPIRED", "expired")
		},
	}

	_, invokeErr := khttp.Invoke(context.Background(), client, testOperation(t), call)
	if invokeErr == nil {
		t.Fatal("expected an error")
	}
	if reads != 1 {
		t.Fatalf("DecodeError ran %d times, want exactly once", reads)
	}
}
