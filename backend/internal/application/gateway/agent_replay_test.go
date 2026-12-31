package gateway

import (
	"bytes"
	"context"
	"encoding/base64"
	"fmt"
	"io"
	"strings"
	"testing"

	"github.com/chenyme/grok2api/backend/internal/infra/provider"
	"github.com/chenyme/grok2api/backend/internal/infra/runtime/memory"
	"github.com/chenyme/grok2api/backend/internal/pkg/reasoningreplay"
)

type replayAttemptAdapter struct {
	*scriptedBuildAdapter
	replay *reasoningreplay.ReasoningReplay
	inputs [][]byte
	key    string
}

func (a *replayAttemptAdapter) ForwardResponse(ctx context.Context, r provider.ResponseResourceRequest) (*provider.Response, error) {
	a.key = r.ReasoningReplayKey
	a.inputs = append(a.inputs, a.replay.Apply(ctx, r.Model, a.key, r.Body))
	res, err := a.scriptedBuildAdapter.ForwardResponse(ctx, r)
	if err == nil {
		res.Body = a.replay.CaptureForDelivery(res.Body, r.Model, a.key, r.Streaming, false, r.ReplayDelivery)
	}
	return res, err
}

func TestZeroGuardDoesNotReplayTheWithheldAnswer(t *testing.T) {
	const body = `{"model":"grok-4.7","stream":true,"store":false,"input":[{"role":"user","content":"请修改界面，调用 apply_layout，传入指定的 layout。"}],"tools":[{"type":"function","name":"apply_layout","parameters":{"type":"object","properties":{"layout":{"type":"string"}},"required":["layout"]}}]}`
	const text = "tool call apply_layout with layout is merge_table_v2"
	proof := func(offset int) string {
		raw := make([]byte, 256)
		for i := range raw {
			raw[i] = byte(i + offset)
		}
		return fmt.Sprintf(`{"type":"reasoning","encrypted_content":%q}`, base64.RawStdEncoding.EncodeToString(raw))
	}
	first := continuationSSE("first", proof(0)+","+strings.Replace(continuationText, "done", text, 1), 0)
	second := continuationSSE("second", proof(1)+","+continuationCall, 350)
	f := newQualityAttemptFixture(t, scriptedBuildResponse{status: 200, body: first})
	id := f.credentials[0].ID
	f.adapter.responses[id] = append(f.adapter.responses[id], scriptedBuildResponse{status: 200, body: second})
	a := &replayAttemptAdapter{scriptedBuildAdapter: f.adapter, replay: reasoningreplay.New(memory.NewReasoningReplayStore(16), reasoningreplay.Config{Enabled: true}, nil)}
	f.service.providers = provider.NewRegistry(a)
	f.service.ConfigureContinuationCheck("cooldown")
	f.service.ConfigureZeroReasoningBlock(true)
	f.service.UpdateMaxAttempts(2)
	res, err := f.service.CreateResponse(t.Context(), Input{PublicModel: "grok-4.7", Streaming: true, RequestID: "test-replay", ClientKey: f.key, PromptCacheKey: "stable", Body: []byte(body)})
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(res.Body)
	res.Finalize(Usage{Reported: true, InputTokens: 32200, OutputTokens: 350}, "second", "")
	res.Body.Close()
	if err != nil || len(a.inputs) != 2 || a.key == "" || !bytes.Contains(got, []byte("second")) {
		t.Fatalf("attempts %d, key set %v, err %v", len(a.inputs), a.key != "", err)
	}
	if !bytes.Equal(a.inputs[0], a.inputs[1]) {
		t.Fatal("withheld reasoning entered the retry")
	}
	next := a.replay.Apply(t.Context(), "grok-4.7", a.key, []byte(`{"input":[{"type":"function_call_output","call_id":"c","output":"done"}]}`))
	if !bytes.Contains(next, []byte("encrypted_content")) {
		t.Fatal("accepted turn did not reach replay")
	}
}
