// [INPUT]: 标准库 RoundTripper、稳定 Operation 与出站治理中间件。
// [OUTPUT]: 让只接受 RoundTripper 的第三方 SDK 复用框架观测能力。
// [POS]: SDK 仍掌握重试、流式读取与响应关闭；适配器只观测单次传输。
// [PROTOCOL]: Update this header on change, then check AGENTS.md

package http

import (
	"context"
	"fmt"
	"net/http"

	"github.com/keelab/keelith/middleware"
	"github.com/keelab/keelith/operation"
)

// NewRoundTripper 用出站治理中间件包装已有 RoundTripper。
//
// 该适配器面向只接受 *http.Client 或 http.RoundTripper 的第三方 SDK：
// 框架负责单次传输的追踪、指标与取消传播，SDK 继续负责重试、签名请求、
// 流式读取和关闭响应。适配器不重放请求体，也不把 4xx/5xx 变成传输错误。
func NewRoundTripper(
	base http.RoundTripper,
	target operation.Operation,
	entries ...middleware.Entry,
) (http.RoundTripper, error) {
	if base == nil {
		return nil, fmt.Errorf("%w: base round tripper is nil", ErrInvalidOption)
	}
	if target.Transport() != "http" {
		return nil, fmt.Errorf(
			"%w: operation transport %q is not http",
			ErrInvalidOption,
			target.Transport(),
		)
	}
	// 没有中间件时无需包装，避免多一层无意义的传输开销。
	if len(entries) == 0 {
		return base, nil
	}
	composed, err := middleware.NewBundle(entries...)
	if err != nil {
		return nil, fmt.Errorf("%w: build round tripper middleware: %w", ErrInvalidOption, err)
	}
	return &sdkTransport{base: base, bundle: composed, target: target}, nil
}

type sdkTransport struct {
	base   http.RoundTripper
	bundle *middleware.Bundle
	target operation.Operation
}

// RoundTrip 只装饰单次传输，响应体所有权仍属于 SDK。
func (transport *sdkTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	if request == nil {
		return nil, fmt.Errorf("%w: request is nil", ErrInvalidCall)
	}
	ctx := request.Context()
	if ctx == nil {
		ctx = context.Background()
	}
	ctx = operation.WithContext(ctx, transport.target)
	// 中间件接收克隆请求，避免修改 SDK 持有的原始请求。
	carrier := request.Clone(ctx)

	var response *http.Response
	handler := transport.bundle.Chain()(middleware.Handler(
		func(ctx context.Context, value any) (any, error) {
			cloned, ok := value.(*http.Request)
			if !ok || cloned == nil {
				return nil, fmt.Errorf("%w: request payload is invalid", ErrInvalidCall)
			}
			// 使用调用链最终的上下文，保留中间件设置的期限与元数据。
			result, err := transport.base.RoundTrip(cloned.WithContext(ctx))
			if err != nil {
				return nil, err
			}
			response = result
			// 响应交由中间件观察，正文仍由 SDK 消费和关闭。
			return result, nil
		},
	))

	observed, err := handler(ctx, carrier)
	if err != nil {
		return nil, err
	}
	if response != nil {
		return response, nil
	}
	if observedResponse, ok := observed.(*http.Response); ok && observedResponse != nil {
		return observedResponse, nil
	}
	return nil, fmt.Errorf("%w: round tripper produced no response", ErrInvalidCall)
}

// NewSDKClient 返回一个把治理能力接入到 Transport 的标准库客户端。
//
// 仅替换 Transport，保留调用方其余的客户端配置。
func NewSDKClient(
	base *http.Client,
	target operation.Operation,
	entries ...middleware.Entry,
) (*http.Client, error) {
	if base == nil {
		return nil, fmt.Errorf("%w: http client is nil", ErrInvalidOption)
	}
	roundTripper := base.Transport
	if roundTripper == nil {
		defaultTripper, ok := http.DefaultTransport.(*http.Transport)
		if !ok {
			return nil, fmt.Errorf("%w: default HTTP transport is not standard", ErrInvalidOption)
		}
		roundTripper = defaultTripper
	}
	wrapped, err := NewRoundTripper(roundTripper, target, entries...)
	if err != nil {
		return nil, err
	}
	cloned := *base
	cloned.Transport = wrapped
	return &cloned, nil
}
