// [INPUT]: 本地公开标记、HTTP 严格路由与 gRPC 严格编码器。
// [OUTPUT]: 未标记错误降级为内部错误，已标记错误保留字段并过滤元数据。
// [POS]: 验证服务边界显式选择公开哪些错误。
// [PROTOCOL]: Update this header on change, then check AGENTS.md

package errors_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	kerrors "github.com/keelab/keelith/errors"
	"github.com/keelab/keelith/operation"
	kgrpc "github.com/keelab/keelith/transport/grpc"
	khttp "github.com/keelab/keelith/transport/http"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestPublicFlagIsLocalOnly(t *testing.T) {
	marked := kerrors.NotFound("PROJECT_MISSING", "missing", kerrors.WithPublic())
	if !marked.Public() {
		t.Fatal("WithPublic must set the flag")
	}
	if kerrors.NotFound("PROJECT_MISSING", "missing").Public() {
		t.Fatal("the flag must be off by default")
	}
	// 公开标记不跨 Frame 传播，远端不应继承本服务的公开决定。
	if kerrors.FromFrame(kerrors.ToFrame(marked)).Public() {
		t.Fatal("the public flag must not travel over Frame")
	}
	// Clone 保留标记。
	if !marked.Clone().Public() {
		t.Fatal("Clone must preserve the public flag")
	}
}

func TestStrictHTTPHidesUnmarkedErrors(t *testing.T) {
	router, err := khttp.NewRouter(
		khttp.WithPublicErrorsOnly(),
		khttp.WithErrorMetadata("request"),
	)
	if err != nil {
		t.Fatalf("NewRouter: %v", err)
	}
	if handleErr := router.Handle(
		http.MethodGet, "/public", testOperation(t), noopDecoder,
		func(context.Context, any) (any, error) {
			return nil, kerrors.NotFound("PROJECT_MISSING", "missing",
				kerrors.WithPublic(),
				kerrors.WithMetadata(map[string]string{"request": "ok", "secret": "private"}))
		},
		khttp.EncodeJSON,
	); handleErr != nil {
		t.Fatalf("Handle public: %v", handleErr)
	}
	if handleErr := router.Handle(
		http.MethodGet, "/private", testOperation(t), noopDecoder,
		func(context.Context, any) (any, error) {
			return nil, kerrors.New(10001, "PROJECT_MISSING", "leaky detail")
		},
		khttp.EncodeJSON,
	); handleErr != nil {
		t.Fatalf("Handle private: %v", handleErr)
	}

	publicRecorder := httptest.NewRecorder()
	router.ServeHTTP(publicRecorder, httptest.NewRequest(http.MethodGet, "/public", nil))
	if publicRecorder.Code != http.StatusNotFound {
		t.Fatalf("public status = %d, want 404", publicRecorder.Code)
	}
	if body := publicRecorder.Body.String(); strings.Contains(body, "private") {
		t.Fatalf("metadata must stay filtered, got %s", body)
	}

	privateRecorder := httptest.NewRecorder()
	router.ServeHTTP(privateRecorder, httptest.NewRequest(http.MethodGet, "/private", nil))
	if privateRecorder.Code != http.StatusInternalServerError {
		t.Fatalf("private status = %d, want 500", privateRecorder.Code)
	}
	var envelope khttp.ErrorEnvelope
	if decodeErr := json.NewDecoder(privateRecorder.Body).Decode(&envelope); decodeErr != nil {
		t.Fatalf("decode envelope: %v", decodeErr)
	}
	if envelope.Reason != "INTERNAL" || envelope.Code != http.StatusInternalServerError {
		t.Fatalf("unmarked error must become a generic internal error, got %+v", envelope)
	}
	if strings.Contains(privateRecorder.Body.String(), "leaky detail") {
		t.Fatal("the internal message must not be exposed")
	}
}

func TestStrictHTTPRejectsCustomEncoder(t *testing.T) {
	// 严格模式依赖默认编码器，混用会静默绕过公开策略。
	_, err := khttp.NewRouter(
		khttp.WithPublicErrorsOnly(),
		khttp.WithErrorEncoder(func(context.Context, http.ResponseWriter, error) {}),
	)
	if err == nil {
		t.Fatal("combining strict mode with a custom encoder must fail")
	}
}

func TestStrictGRPCHidesUnmarkedErrors(t *testing.T) {
	codec, err := kgrpc.NewErrorCodec("request")
	if err != nil {
		t.Fatalf("NewErrorCodec: %v", err)
	}
	strict := codec.PublicErrorsOnly()

	marked := kerrors.NotFound("PROJECT_MISSING", "missing",
		kerrors.WithPublic(),
		kerrors.WithMetadata(map[string]string{"request": "ok", "secret": "private"}))
	encoded := strict.Encode(marked)
	if status.Code(encoded) != codes.NotFound {
		t.Fatalf("public error code = %v, want NotFound", status.Code(encoded))
	}
	restored, ok := kerrors.As(codec.Decode(encoded))
	if !ok || restored.Code() != 404 || restored.Public() {
		t.Fatalf("unexpected restored error: %v %v", restored, ok)
	}
	if len(restored.Metadata()) != 1 || restored.Metadata()["request"] != "ok" {
		t.Fatalf("metadata must keep only the allowlist, got %v", restored.Metadata())
	}

	// 404 走数字映射本应是 NotFound，严格模式下必须降级为 Internal。
	unmarked := kerrors.New(404, "PROJECT_MISSING", "leaky detail")
	if got := status.Code(strict.Encode(unmarked)); got != codes.Internal {
		t.Fatalf("unmarked error code = %v, want Internal", got)
	}
	if got := status.Code(codec.Encode(unmarked)); got != codes.NotFound {
		t.Fatalf("the default codec must keep the numeric mapping, got %v", got)
	}
	// PublicErrorsOnly 返回新实例，原编码器继续沿用宽松策略。
	if got := status.Code(codec.Encode(marked)); got != codes.NotFound {
		t.Fatalf("the original codec must still be lenient, got %v", got)
	}
}

func TestStrictModeKeepsCauseForDiagnosis(t *testing.T) {
	cause := errors.New("store down")
	marked := kerrors.Unavailable("STORE", "unavailable",
		kerrors.WithPublic(), kerrors.WithCause(cause))

	if !errors.Is(marked, cause) {
		t.Fatal("the cause must remain reachable for local diagnosis")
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
