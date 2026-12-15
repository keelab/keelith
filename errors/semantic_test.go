// [INPUT]: errors 包的语义查询 API 和标准库错误链。
// [OUTPUT]: 首个匹配语义、nil 与普通错误的边界行为。
// [POS]: 验证语义查询不跨过外层框架错误。
// [PROTOCOL]: Update this header on change, then check AGENTS.md

package errors_test

import (
	"errors"
	"fmt"
	"testing"

	kerrors "github.com/keelab/keelith/errors"
)

func TestSemanticQueryFirstMatch(t *testing.T) {
	inner := kerrors.New(10001, "PROJECT_MISSING", "project missing")
	wrapped := fmt.Errorf("adapter: %w", inner)

	found, ok := kerrors.As(wrapped)
	if !ok || found != inner {
		t.Fatalf("As should return the first framework error, got %v %v", found, ok)
	}
	if got := kerrors.Code(wrapped); got != 10001 {
		t.Fatalf("Code = %d, want 10001", got)
	}
	if got := kerrors.Reason(wrapped); got != "PROJECT_MISSING" {
		t.Fatalf("Reason = %q, want PROJECT_MISSING", got)
	}
	if !kerrors.IsCode(wrapped, 10001) {
		t.Fatal("IsCode should match 10001")
	}
	if !kerrors.IsReason(wrapped, "PROJECT_MISSING") {
		t.Fatal("IsReason should match PROJECT_MISSING")
	}
	if !kerrors.Match(wrapped, 10001, "PROJECT_MISSING") {
		t.Fatal("Match should match code and reason together")
	}
	if kerrors.Match(wrapped, 10001, "OTHER") {
		t.Fatal("Match must require both fields")
	}
}

func TestSemanticQueryOuterWins(t *testing.T) {
	inner := kerrors.New(10001, "PROJECT_MISSING", "project missing")
	outer := kerrors.Wrap(inner, 500, "GATEWAY", "gateway failed")

	// 外层框架错误是首个匹配结果，不得被更深的框架错误覆盖。
	if got := kerrors.Code(outer); got != 500 {
		t.Fatalf("Code = %d, want outer 500", got)
	}
	if got := kerrors.Reason(outer); got != "GATEWAY" {
		t.Fatalf("Reason = %q, want outer GATEWAY", got)
	}
	if kerrors.IsCode(outer, 10001) {
		t.Fatal("IsCode must not fall through to the inner framework error")
	}
}

func TestSemanticQueryNilAndPlainError(t *testing.T) {
	plain := errors.New("plain")

	for name, err := range map[string]error{"nil": nil, "plain": plain} {
		if _, ok := kerrors.As(err); ok {
			t.Fatalf("%s: As should not match", name)
		}
		if got := kerrors.Code(err); got != 0 {
			t.Fatalf("%s: Code = %d, want 0", name, got)
		}
		if got := kerrors.Reason(err); got != "" {
			t.Fatalf("%s: Reason = %q, want empty", name, got)
		}
		if kerrors.Match(err, 0, "") {
			t.Fatalf("%s: Match should not match", name)
		}
	}
}
