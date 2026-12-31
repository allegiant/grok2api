package gateway

import (
	"context"
	"errors"
	"net/http"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
	neterrorpkg "github.com/chenyme/grok2api/backend/internal/pkg/neterror"
)

const (
	// Bound memory per held request, including any echoed tools and SSE envelopes.
	usageGuardLimit                         = 8 << 20
	blockedZeroReasoning continuationSignal = "zero_reasoning"
	blockedZeroBurst     continuationSignal = "zero_reasoning_burst"
	guardLimit           continuationSignal = "response_guard_limit"
	guardInterrupted     continuationSignal = "response_guard_interrupted"
)

// ConfigureZeroReasoningBlock is startup-only. A block alone never disables an account.
func (s *Service) ConfigureZeroReasoningBlock(enabled bool) {
	s.blockZeroReasoning = enabled
}

// ConfigureZeroReasoningBurst enables the short stream check independently
// of background reviews. The full zero-usage guard takes precedence.
func (s *Service) ConfigureZeroReasoningBurst(enabled bool) {
	s.blockZeroBurst = enabled
}

func (a *agentInspection) checkDelivery(st *qualityScanState) bool {
	a.usage, a.responseID = st.usage, st.responseID
	switch {
	case a.blockZero && st.finalZeroReasoningOutput != nil:
		a.blocked = blockedZeroReasoning
		if a.burstOnly {
			a.blocked = blockedZeroBurst
		}
		a.zeroToolCall = st.continuation.tool && !st.nonTextOutput
	case !st.terminal || st.continuation.invalid:
		a.blocked, a.blockErr = guardInterrupted, neterrorpkg.ErrUpstreamStreamIncomplete
	}
	// Client tool arguments are still in the buffer. A server-side action,
	// refusal or incomplete result must never be retried by this guard.
	a.retrySafe = a.summary.sent == 0 && (a.blocked == blockedZeroReasoning || a.blocked == blockedZeroBurst) && st.validCompletion &&
		!st.continuation.invalid && !st.nonTextOutput && !st.otherOutput
	return a.blocked != ""
}

func (a *agentInspection) failure(c account.Credential) *UpstreamFailure {
	f := &UpstreamFailure{HTTPStatus: http.StatusUnprocessableEntity, Code: string(a.blocked), AccountID: c.ID, AccountName: c.Name}
	switch a.blocked {
	case blockedZeroBurst:
		f.PublicMessage = "请求要求推理，上游报告推理用量为 0，且输出集中在 1 毫秒内。网关已拦截本轮输出。"
	case blockedZeroReasoning:
		f.PublicMessage = "本次请求已开启推理，上游报告推理用量为 0。网关已拦截本轮回复和工具调用。"
	case guardLimit:
		f.PublicMessage = "上游响应超过交付前检查的缓冲上限，网关已停止交付。请缩短单次输出。"
	case guardInterrupted:
		f = newTransportUpstreamFailure(a.blockErr, c.ID, c.Name)
		switch {
		case errors.Is(a.blockErr, neterrorpkg.ErrReasoningStall):
			f.Code, f.PublicMessage = neterrorpkg.ReasoningStallCode, "上游推理停滞，本轮未完成"
		case neterrorpkg.IsUpstreamOutputLoop(a.blockErr):
			f.Code, f.PublicMessage = "upstream_output_loop", "上游输出陷入循环"
		case errors.Is(a.blockErr, neterrorpkg.ErrUpstreamStreamIncomplete):
			f.Code, f.PublicMessage = "upstream_stream_incomplete", "上游响应未完整结束"
		case errors.Is(a.blockErr, context.Canceled):
			f.HTTPStatus, f.Code, f.PublicMessage = 499, "request_canceled", "请求已取消"
		}
	}
	return f
}
