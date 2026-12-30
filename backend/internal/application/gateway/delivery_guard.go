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
	guardLimit           continuationSignal = "response_guard_limit"
	guardInterrupted     continuationSignal = "response_guard_interrupted"
)

// ConfigureZeroReasoningBlock is startup-only. A block alone never disables an account.
func (s *Service) ConfigureZeroReasoningBlock(enabled bool) {
	s.blockZeroReasoning = enabled
}

func (a *agentInspection) checkDelivery(st *qualityScanState, mixed bool) bool {
	a.usage, a.responseID = st.usage, st.responseID
	switch {
	case a.verify && st.completed && !mixed && !st.continuation.invalid &&
		(st.continuation.finding == unverifiedTestPass || st.continuation.finding == contradictedTestPass || st.continuation.finding == unverifiedWrite):
		a.blocked = st.continuation.finding
	case a.blockZero && st.finalZeroReasoningOutput != nil:
		a.blocked = blockedZeroReasoning
		a.zeroToolCall = st.continuation.tool && !st.nonTextOutput
	case !st.terminal || st.continuation.invalid:
		a.blocked, a.blockErr = guardInterrupted, neterrorpkg.ErrUpstreamStreamIncomplete
	}
	// Client tool arguments are still in the buffer. A server-side action,
	// refusal or incomplete result must never be retried by this guard.
	a.retrySafe = a.summary.sent == 0 && a.blocked != "" && a.blocked != guardInterrupted && st.validCompletion &&
		!st.continuation.invalid && !st.nonTextOutput && !st.otherOutput
	return a.blocked != ""
}

func (a *agentInspection) failure(c account.Credential) *UpstreamFailure {
	f := &UpstreamFailure{HTTPStatus: http.StatusUnprocessableEntity, Code: string(a.blocked), AccountID: c.ID, AccountName: c.Name}
	switch a.blocked {
	case unverifiedTestPass:
		f.PublicMessage = "上游报告验证通过，但本轮缺少对应的执行回执。网关已拦截该报告，请核验后再继续。"
	case contradictedTestPass:
		f.PublicMessage = "上游报告测试通过，但本轮测试返回失败。网关已拦截该报告，请检查测试结果。"
	case unverifiedWrite:
		f.PublicMessage = "上游声称已修改文件，但本轮只有读取记录。网关已拦截该回复，请核对实际修改。"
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
