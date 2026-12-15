// [INPUT]: errors 分类与 HTTP/gRPC 传输映射。
// [OUTPUT]: 显式分类覆盖数字码映射，业务码保持原值。
// [POS]: 验证应用码与传输状态解耦。
// [PROTOCOL]: Update this header on change, then check AGENTS.md

package errors_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/keelab/keelith"
	kerrors "github.com/keelab/keelith/errors"
	kgrpc "github.com/keelab/keelith/transport/grpc"
	khttp "github.com/keelab/keelith/transport/http"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// businessError 用 10001 表示业务码，它不在 400-599 区间内。
func businessError() *kerrors.Error {
	return kerrors.New(10001, "PROJECT_MISSING", "project not found",
		kerrors.WithKind(kerrors.KindNotFound))
}

func TestKindPreservesBusinessCode(t *testing.T) {
	err := businessError()

	if err.Code() != 10001 {
		t.Fatalf("Code = %d, want 10001", err.Code())
	}
	if err.Kind() != kerrors.KindNotFound {
		t.Fatalf("Kind = %q, want not_found", err.Kind())
	}
	if err.Reason() != "PROJECT_MISSING" {
		t.Fatalf("Reason must be unchanged, got %q", err.Reason())
	}
}

func TestKindSurvivesFrame(t *testing.T) {
	restored := kerrors.FromFrame(kerrors.ToFrame(businessError()))

	if restored.Kind() != kerrors.KindNotFound {
		t.Fatalf("Kind = %q, want not_found after Frame round trip", restored.Kind())
	}
	if restored.Code() != 10001 {
		t.Fatalf("Code = %d, want 10001 after Frame round trip", restored.Code())
	}
}

func TestKindAbsentFallsBackToCode(t *testing.T) {
	// 未设置分类时保持旧的数字码映射。
	legacy := kerrors.New(404, "PROJECT_MISSING", "project missing")
	if legacy.Kind() != "" {
		t.Fatalf("Kind = %q, want empty", legacy.Kind())
	}
	if got := kerrors.FromFrame(kerrors.ToFrame(legacy)).Kind(); got != "" {
		t.Fatalf("empty Kind must not become non-empty, got %q", got)
	}
}

func TestKindEncodesOverHTTP(t *testing.T) {
	app, err := keelith.New(
		keelith.WithHTTP("127.0.0.1:0"),
		keelith.WithOutput(io.Discard),
		keelith.WithRoute("GET", "/project", func(context.Context, *http.Request) (any, error) {
			return nil, businessError()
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

	recorder := httptest.NewRecorder()
	app.HTTPServer().Handler().ServeHTTP(
		recorder, httptest.NewRequest(http.MethodGet, "/project", nil))

	if recorder.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404", recorder.Code)
	}
	var envelope khttp.ErrorEnvelope
	if decodeErr := json.NewDecoder(recorder.Body).Decode(&envelope); decodeErr != nil {
		t.Fatalf("decode envelope: %v", decodeErr)
	}
	// 状态变成 404，但 JSON 里的业务码必须仍是 10001。
	if envelope.Code != 10001 {
		t.Fatalf("envelope code = %d, want business code 10001", envelope.Code)
	}
	if envelope.Reason != "PROJECT_MISSING" {
		t.Fatalf("envelope reason = %q, want PROJECT_MISSING", envelope.Reason)
	}
}

func TestKindEncodesOverGRPC(t *testing.T) {
	codec, err := kgrpc.NewErrorCodec()
	if err != nil {
		t.Fatalf("NewErrorCodec: %v", err)
	}

	encoded := codec.Encode(businessError())
	converted, ok := status.FromError(encoded)
	if !ok {
		t.Fatal("Encode did not produce a status error")
	}
	if converted.Code() != codes.NotFound {
		t.Fatalf("code = %v, want NotFound", converted.Code())
	}

	decoded, decodeOK := kerrors.As(codec.Decode(encoded))
	if !decodeOK || decoded.Code() != 10001 {
		t.Fatalf("business code must survive the round trip, got %v %v", decoded, decodeOK)
	}
	if decoded.Kind() != kerrors.KindNotFound {
		t.Fatalf("Kind = %q, want not_found after gRPC round trip", decoded.Kind())
	}
}

func TestKindKeyRejectedAsMetadata(t *testing.T) {
	// 分类占用保留元数据键，业务不得复用。
	if _, err := kgrpc.NewErrorCodec("keelith_kind"); err == nil {
		t.Fatal("keelith_kind must be rejected as a business metadata key")
	}
}
