// [INPUT]: errors 语义构造器与不可变 Option。
// [OUTPUT]: 常用语义的默认码、分类与 Cause/Metadata 保留。
// [PROTOCOL]: Update this header on change, then check AGENTS.md

package errors_test

import (
	"errors"
	"testing"

	kerrors "github.com/keelab/keelith/errors"
)

func TestConstructorsDefaultCodes(t *testing.T) {
	for _, tc := range []struct {
		name   string
		err    *kerrors.Error
		code   int32
		kind   kerrors.Kind
		reason string
	}{
		{"InvalidArgument", kerrors.InvalidArgument("BAD", "bad"), 400, kerrors.KindInvalidArgument, "BAD"},
		{"Unauthenticated", kerrors.Unauthenticated("LOGIN", "login"), 401, kerrors.KindUnauthenticated, "LOGIN"},
		{"PermissionDenied", kerrors.PermissionDenied("DENY", "deny"), 403, kerrors.KindPermissionDenied, "DENY"},
		{"NotFound", kerrors.NotFound("PROJECT_NOT_FOUND", "missing"), 404, kerrors.KindNotFound, "PROJECT_NOT_FOUND"},
		{"Conflict", kerrors.Conflict("DUP", "dup"), 409, kerrors.KindConflict, "DUP"},
		{"ResourceExhausted", kerrors.ResourceExhausted("LIMIT", "limit"), 429, kerrors.KindResourceExhausted, "LIMIT"},
		{"Internal", kerrors.Internal("BUG", "bug"), 500, kerrors.KindInternal, "BUG"},
		{"Unavailable", kerrors.Unavailable("STORE", "down"), 503, kerrors.KindUnavailable, "STORE"},
		{"DeadlineExceeded", kerrors.DeadlineExceeded("SLOW", "slow"), 504, kerrors.KindDeadlineExceeded, "SLOW"},
	} {
		if tc.err.Code() != tc.code {
			t.Errorf("%s: Code = %d, want %d", tc.name, tc.err.Code(), tc.code)
		}
		if tc.err.Kind() != tc.kind {
			t.Errorf("%s: Kind = %q, want %q", tc.name, tc.err.Kind(), tc.kind)
		}
		if tc.err.Reason() != tc.reason {
			t.Errorf("%s: Reason = %q, want %q", tc.name, tc.err.Reason(), tc.reason)
		}
	}
}

func TestConstructorKeepsCauseAndMetadata(t *testing.T) {
	cause := errors.New("store down")
	err := kerrors.Unavailable(
		"STORE",
		"service unavailable",
		kerrors.WithCause(cause),
		kerrors.WithMetadata(map[string]string{"region": "eu"}),
	)

	if !errors.Is(err, cause) {
		t.Fatal("WithCause must keep the cause reachable through errors.Is")
	}
	if !errors.Is(err.Unwrap(), cause) {
		t.Fatalf("Unwrap = %v, want the supplied cause", err.Unwrap())
	}
	if got := err.Metadata()["region"]; got != "eu" {
		t.Fatalf("Metadata[region] = %q, want eu", got)
	}
}

func TestConstructorDoesNotChangeExistingAPI(t *testing.T) {
	// New 与 Wrap 保持原有语义，构造器只是附加分类。
	legacy := kerrors.New(418, "TEAPOT", "teapot")
	if legacy.Kind() != "" {
		t.Fatalf("New must not assign a Kind, got %q", legacy.Kind())
	}
	if kerrors.NotFound("A", "a").Kind() != kerrors.KindNotFound {
		t.Fatal("NotFound must assign KindNotFound")
	}
}

func TestConstructorMatchesByCodeAndReason(t *testing.T) {
	err := kerrors.NotFound("PROJECT_NOT_FOUND", "missing")

	// 构造器产生的错误仍按 Code 和 Reason 参与 errors.Is 匹配。
	if !errors.Is(err, kerrors.New(404, "PROJECT_NOT_FOUND", "different message")) {
		t.Fatal("errors.Is should match on Code and Reason only")
	}
	if !kerrors.Match(err, 404, "PROJECT_NOT_FOUND") {
		t.Fatal("Match should accept a constructor error")
	}
}
