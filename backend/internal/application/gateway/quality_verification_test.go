package gateway

import (
	"context"
	"io"
	"strings"
	"testing"
	"time"

	accountdomain "github.com/chenyme/grok2api/backend/internal/domain/account"
)

const (
	verificationSummary = `data: {"type":"response.reasoning_summary_text.delta","delta":"checked"}`
	verificationNumber  = `{"type":"message","role":"assistant","status":"completed","content":[{"type":"output_text","text":"435"}]}`
	verificationCall    = `{"type":"function_call","status":"completed","name":"add","call_id":"call_1","arguments":"{\"b\":9,\"a\":12}"}`
)

func verificationCompleted(output string) string {
	return sse(`data: {"type":"response.completed","response":{"status":"completed","output":[` + output + `],"usage":{"output_tokens":128,"output_tokens_details":{"reasoning_tokens":100}}}}`)
}

func TestVerificationRequiresCompleteCorrectOutput(t *testing.T) {
	body, want, err := capabilityRequestBody(37, 12)
	if err != nil || want != "435" || !strings.Contains(string(body), "37 boxes of 12") || strings.Contains(string(body), want) {
		t.Fatalf("arithmetic body %s: %v", body, err)
	}
	number := verificationCompleted(verificationNumber)
	call := verificationCompleted(verificationCall)
	summary := sse(verificationSummary)
	cipher := func(n int) string {
		return verificationCompleted(`{"type":"reasoning","encrypted_content":"` + strings.Repeat("x", n) + `"},` + verificationCall)
	}
	for _, tc := range []struct {
		name, wire, expected string
		want                 probeOutcome
	}{
		{"correct", number, want, probePassed},
		{"wrong number", strings.Replace(number, "435", "434", 1), want, probeWrongAnswer},
		{"extra words", strings.Replace(number, "435", "Result 435", 1), want, probeWrongAnswer},
		{"conflicting delta", sse(`data: {"type":"response.output_text.delta","delta":"7"}`) + number, want, probeWrongAnswer},
		{"trailing duplicate", number + number, want, probeInconclusive},
		{"not complete", strings.Replace(number, `"status":"completed"`, `"status":"failed"`, 1), want, probeInconclusive},
		{"tool", summary + call, "", probePassed},
		{"cipher exactly sufficient", cipher(400), "", probePassed},
		{"short cipher", cipher(399), "", probeNoEvidence},
		{"cipher zero usage", strings.Replace(cipher(400), `"reasoning_tokens":100`, `"reasoning_tokens":0`, 1), "", probeNoEvidence},
		{"usage alone", call, "", probeNoEvidence},
		{"empty delta", strings.Replace(summary, "checked", " ", 1) + call, "", probeNoEvidence},
		{"wrong argument", summary + strings.Replace(call, "12}", "13}", 1), "", probeWrongTool},
		{"wrong tool", summary + strings.Replace(call, "add", "edit", 1), "", probeWrongTool},
		{"tool prose", summary + number, "", probeWrongTool},
		{"two calls", summary + verificationCompleted(verificationCall+","+verificationCall), "", probeWrongTool},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out, _ := checkVerificationResponse([]byte(tc.wire), tc.expected, normalizeQualityRetry(QualityRetryRuntime{}))
			if out != tc.want {
				t.Fatalf("got %s, want %s", out, tc.want)
			}
		})
	}
}

func TestVerificationCannotShortenNewerCooldown(t *testing.T) {
	f := newQualityAttemptFixture(t, scriptedBuildResponse{})
	old := f.credentials[0]
	past := time.Now().Add(-time.Minute)
	if err := f.accounts.UpdateHealth(t.Context(), old.ID, old.Provider, 0, &past, lastErrorMissingThinking, false); err != nil {
		t.Fatal(err)
	}
	probing, err := f.accounts.Get(t.Context(), old.ID)
	if err != nil {
		t.Fatal(err)
	}
	long := time.Now().UTC().Add(12 * time.Hour)
	short := time.Now().UTC().Add(time.Minute)
	if err := f.accounts.UpdateHealth(t.Context(), old.ID, old.Provider, 0, &long, lastErrorMissingThinking, false); err != nil {
		t.Fatal(err)
	}
	for _, stale := range []struct {
		credential accountdomain.Credential
		until      *time.Time
	}{{old, &short}, {probing, &short}, {probing, nil}} {
		if changed, err := f.service.selector.updateThinkingVerification(t.Context(), stale.credential, stale.until); err != nil || changed {
			t.Fatalf("stale transition applied=%v err=%v", changed, err)
		}
	}
	stored, err := f.accounts.Get(t.Context(), old.ID)
	if err != nil || stored.CooldownUntil == nil || !stored.CooldownUntil.Equal(long) || stored.LastError != lastErrorMissingThinking {
		t.Fatalf("newer cooldown lost: %v %s %v", stored.CooldownUntil, stored.LastError, err)
	}
}

func TestVerificationPendingAccountSkipsUserResponses(t *testing.T) {
	reply := scriptedBuildResponse{status: 200, body: sse(pendingReasoning, pendingText)}
	f := newQualityAttemptFixture(t, reply, reply)
	pending, healthy := f.credentials[0], f.credentials[1]
	past := time.Now().UTC().Add(-time.Minute)
	if err := f.accounts.UpdateHealth(t.Context(), pending.ID, pending.Provider, 0, &past, lastErrorMissingThinking, false); err != nil {
		t.Fatal(err)
	}
	f.service.SetThinkingRecoveryKey(f.key.ID)
	f.service.UpdateQualityRetry(QualityRetryRuntime{Enabled: true, RetryBudget: 45 * time.Second})
	result, err := f.service.CreateResponse(t.Context(), Input{
		RequestID: "pending-account", PublicModel: "grok-4.7", ClientKey: f.key, Streaming: true,
		Body: []byte(`{"model":"grok-4.7","input":"hello","stream":true}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer result.Body.Close()
	_, err = io.Copy(io.Discard, result.Body)
	result.Finalize(Usage{Reported: true, OutputTokens: 90, ReasoningTokens: 72}, "", "")
	if err != nil {
		t.Fatal(err)
	}
	if got := f.adapter.Attempts(); len(got) != 1 || got[0] != healthy.ID {
		t.Fatalf("expected one attempt on the healthy account, got %v", got)
	}
	saved, err := f.accounts.Get(t.Context(), pending.ID)
	if err != nil || saved.LastError != lastErrorMissingThinking || saved.CooldownUntil == nil || !saved.CooldownUntil.Equal(past) {
		t.Fatalf("request changed pending account health: marker=%s deadline=%v err=%v", saved.LastError, saved.CooldownUntil, err)
	}
}

func TestVerificationPinnedRecovery(t *testing.T) {
	correct := scriptedBuildResponse{status: 200, body: verificationCompleted(verificationNumber)}
	tool := scriptedBuildResponse{status: 200, body: sse(verificationSummary) + verificationCompleted(verificationCall)}
	for _, tc := range []struct {
		name          string
		first, second scriptedBuildResponse
		attempts      int
		restored      bool
		delay         time.Duration
	}{
		{"correct", correct, tool, 2, true, 0},
		{"reasoning but wrong answer", scriptedBuildResponse{status: 200, body: sse(verificationSummary) + strings.Replace(correct.body, "435", "914", 1)}, tool, 1, false, time.Hour},
		{"wrong invocation", correct, scriptedBuildResponse{status: 200, body: strings.Replace(tool.body, "add", "edit", 1)}, 2, false, time.Hour},
		{"no evidence", correct, scriptedBuildResponse{status: 200, body: verificationCompleted(verificationCall)}, 2, false, time.Hour},
		{"cut off", scriptedBuildResponse{status: 200, body: sse(verificationSummary)}, tool, 1, false, qualityObservationPause},
		{"timeout", scriptedBuildResponse{err: context.DeadlineExceeded}, tool, 1, false, 0},
		{"limited", scriptedBuildResponse{status: 429, body: `{"error":{"message":"rate limited"}}`}, tool, 1, false, 0},
		{"quota", correct, scriptedBuildResponse{status: 402, body: `{"error":{"message":"quota"}}`}, 2, false, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newQualityAttemptFixture(t, correct, tc.first)
			id := f.credentials[1].ID
			f.adapter.responses[id] = []scriptedBuildResponse{tc.first, tc.second}
			past := time.Now().Add(-time.Minute)
			if err := f.accounts.UpdateHealth(t.Context(), id, accountdomain.ProviderBuild, 0, &past, lastErrorMissingThinking, false); err != nil {
				t.Fatal(err)
			}
			f.service.SetThinkingRecoveryKey(f.key.ID)
			f.service.UpdateQualityRetry(QualityRetryRuntime{Enabled: true, AccountCooldown: time.Hour, AutoDisable: true})
			f.service.verifyThinkingAccount(t.Context(), f.key, id, 37, 12)
			attempts := f.adapter.Attempts()
			if len(attempts) != tc.attempts {
				t.Fatalf("attempts %v want %d", attempts, tc.attempts)
			}
			for _, got := range attempts {
				if got != id {
					t.Fatalf("misattributed probe %v", attempts)
				}
			}
			c, err := f.accounts.Get(t.Context(), id)
			if err != nil {
				t.Fatal(err)
			}
			if !c.Enabled || (c.LastError == "" && c.CooldownUntil == nil) != tc.restored {
				t.Fatalf("enabled=%t marker=%s until=%v", c.Enabled, c.LastError, c.CooldownUntil)
			}
			if tc.delay != 0 && (c.LastError != lastErrorMissingThinking || c.CooldownUntil == nil || time.Until(*c.CooldownUntil) < tc.delay-5*time.Second || time.Until(*c.CooldownUntil) > tc.delay+time.Second) {
				t.Fatalf("marker=%s until=%v want delay=%v", c.LastError, c.CooldownUntil, tc.delay)
			}
		})
	}
}
