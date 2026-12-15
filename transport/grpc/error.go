// Package grpc provides Keelith's grpc-go transport.
package grpc

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"

	kerrors "github.com/keelab/keelith/errors"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	errorKindKey  = "keelith_kind"
	errorDomain   = "keelith.anniext.cn"
	errorCodeKey  = "keelith_code"
	defaultReason = "GRPC_ERROR"
)

var (
	// ErrInvalidOption means a transport option is unsafe or incomplete.
	ErrInvalidOption = errors.New("grpc transport: invalid option")
	// ErrAlreadyStarted means Server.Start was called more than once.
	ErrAlreadyStarted = errors.New("grpc transport: server already started")
	// ErrNilContext means a public operation received a nil context.
	ErrNilContext = errors.New("grpc transport: nil context")
)

// ErrorCodec maps immutable Keelith Errors to gRPC status details.
type ErrorCodec struct {
	strict  bool
	allowed []string
}

// NewErrorCodec constructs an ErrorCodec with a wire metadata allowlist.
func NewErrorCodec(allowedMetadata ...string) (*ErrorCodec, error) {
	allowed := make([]string, 0, len(allowedMetadata))
	seen := make(map[string]struct{}, len(allowedMetadata))
	for _, key := range allowedMetadata {
		normalized := strings.ToLower(strings.TrimSpace(key))
		if normalized == "" || normalized == errorCodeKey || normalized == errorKindKey {
			return nil, fmt.Errorf("%w: error metadata key %q", ErrInvalidOption, key)
		}
		if _, duplicate := seen[normalized]; duplicate {
			return nil, fmt.Errorf(
				"%w: duplicate error metadata key %q",
				ErrInvalidOption,
				normalized,
			)
		}
		seen[normalized] = struct{}{}
		allowed = append(allowed, normalized)
	}
	sort.Strings(allowed)
	return &ErrorCodec{allowed: allowed}, nil
}

// PublicErrorsOnly 返回严格编码器，不改变已有实例或远端解码结果。
func (codec *ErrorCodec) PublicErrorsOnly() *ErrorCodec {
	return &ErrorCodec{strict: true, allowed: codec.allowedKeys()}
}

// Encode converts err to a gRPC-compatible status error.
func (codec *ErrorCodec) Encode(err error) error {
	if err == nil {
		return nil
	}
	frameworkErr, matched := kerrors.As(err)
	strict := codec != nil && codec.strict
	// 严格模式只公开服务边界显式标记的错误，其余按内部错误返回。
	if strict && (!matched || !frameworkErr.Public()) {
		return status.Error(codes.Internal, "internal server error")
	}
	// 旧协议优先处理上下文错误。显式分类和严格模式不让内部 Cause 覆盖公开语义。
	if !strict && frameworkErr.Kind() == "" &&
		(errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) {
		return status.FromContextError(err).Err()
	}

	if !matched {
		if _, ok := status.FromError(err); ok {
			return err
		}
		return status.Error(codes.Internal, "internal server error")
	}
	detailMetadata := map[string]string{
		errorCodeKey: strconv.FormatInt(int64(frameworkErr.Code()), 10),
	}
	if frameworkErr.Kind() != "" {
		detailMetadata[errorKindKey] = string(frameworkErr.Kind())
	}
	allowed := make(map[string]struct{}, len(codec.allowedKeys()))
	for _, key := range codec.allowedKeys() {
		allowed[key] = struct{}{}
	}
	for key, value := range frameworkErr.Metadata() {
		normalized := strings.ToLower(key)
		if _, ok := allowed[normalized]; ok {
			detailMetadata[normalized] = value
		}
	}
	detail := &errdetails.ErrorInfo{
		Reason:   normalizeReason(frameworkErr.Reason()),
		Domain:   errorDomain,
		Metadata: detailMetadata,
	}
	target := status.New(errorCode(frameworkErr), frameworkErr.Message())
	withDetails, detailErr := target.WithDetails(detail)
	if detailErr != nil {
		return target.Err()
	}
	return withDetails.Err()
}

// Decode restores a Keelith Error when status details were produced by
// ErrorCodec.
func (codec *ErrorCodec) Decode(err error) error {
	if err == nil {
		return nil
	}
	target, ok := status.FromError(err)
	if !ok {
		return err
	}
	for _, detail := range target.Details() {
		info, detailOK := detail.(*errdetails.ErrorInfo)
		if !detailOK || info.GetDomain() != errorDomain {
			continue
		}
		code, parseErr := strconv.ParseInt(info.GetMetadata()[errorCodeKey], 10, 32)
		if parseErr != nil {
			continue
		}
		metadata := make(map[string]string)
		for _, key := range codec.allowedKeys() {
			if value, exists := info.GetMetadata()[key]; exists {
				metadata[key] = value
			}
		}
		return kerrors.New(
			int32(code),
			info.GetReason(),
			target.Message(),
			kerrors.WithKind(kerrors.Kind(info.GetMetadata()[errorKindKey])),
			kerrors.WithMetadata(metadata),
		)
	}
	return err
}

func (codec *ErrorCodec) allowedKeys() []string {
	if codec == nil {
		return nil
	}
	return codec.allowed
}

func normalizeReason(reason string) string {
	if reason == "" {
		return defaultReason
	}
	return reason
}

func codeToGRPC(code int32) codes.Code {
	switch code {
	case 400:
		return codes.InvalidArgument
	case 401:
		return codes.Unauthenticated
	case 403:
		return codes.PermissionDenied
	case 404:
		return codes.NotFound
	case 409:
		return codes.Aborted
	case 412:
		return codes.FailedPrecondition
	case 413, 429:
		return codes.ResourceExhausted
	case 499:
		return codes.Canceled
	case 501:
		return codes.Unimplemented
	case 503:
		return codes.Unavailable
	case 504:
		return codes.DeadlineExceeded
	default:
		return codes.Internal
	}
}

// errorCode 优先使用显式分类，未设置时沿用数字码映射。
func errorCode(e *kerrors.Error) codes.Code {
	switch e.Kind() {
	case "":
		return codeToGRPC(e.Code())
	case kerrors.KindInvalidArgument:
		return codes.InvalidArgument
	case kerrors.KindUnauthenticated:
		return codes.Unauthenticated
	case kerrors.KindPermissionDenied:
		return codes.PermissionDenied
	case kerrors.KindNotFound:
		return codes.NotFound
	case kerrors.KindConflict:
		return codes.Aborted
	case kerrors.KindResourceExhausted:
		return codes.ResourceExhausted
	case kerrors.KindInternal:
		return codes.Internal
	case kerrors.KindUnavailable:
		return codes.Unavailable
	case kerrors.KindDeadlineExceeded:
		return codes.DeadlineExceeded
	default:
		return codes.Internal
	}
}
