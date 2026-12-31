package inference

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	accountapp "github.com/chenyme/grok2api/backend/internal/application/account"
	keyapp "github.com/chenyme/grok2api/backend/internal/application/clientkey"
	"github.com/chenyme/grok2api/backend/internal/application/gateway"
	modelapp "github.com/chenyme/grok2api/backend/internal/application/model"
	"github.com/chenyme/grok2api/backend/internal/domain/account"
	"github.com/chenyme/grok2api/backend/internal/domain/clientkey"
	"github.com/chenyme/grok2api/backend/internal/infra/egress"
	"github.com/chenyme/grok2api/backend/internal/infra/persistence/relational"
	"github.com/chenyme/grok2api/backend/internal/infra/provider"
	"github.com/chenyme/grok2api/backend/internal/infra/provider/cli"
	"github.com/chenyme/grok2api/backend/internal/infra/provider/console"
	"github.com/chenyme/grok2api/backend/internal/infra/runtime/memory"
	"github.com/chenyme/grok2api/backend/internal/infra/security"
	"github.com/chenyme/grok2api/backend/internal/transport/http/middleware"
	"github.com/gin-gonic/gin"
)

// Only the upstream HTTP server is scripted. Drive the normal transport,
// adapters, SQLite audit and continuation worker on disposable accounts.
func TestAgentPassthroughHTTP(t *testing.T) {
	for _, p := range []account.Provider{account.ProviderBuild, account.ProviderConsole} {
		for _, path := range []string{"/responses", "/chat/completions", "/messages"} {
			for _, stream := range []bool{true, false} {
				for _, tool := range []bool{false, true} {
					t.Run(fmt.Sprintf("%s%s/stream=%t/tool=%t", p, path, stream, tool), func(t *testing.T) {
						testAgentPassthroughHTTP(t, p, path, stream, tool, false)
					})
				}
			}
		}
	}
}

func TestRequiredFunctionReviewHTTP(t *testing.T) {
	for _, p := range []account.Provider{account.ProviderBuild, account.ProviderConsole} {
		t.Run(string(p), func(t *testing.T) {
			testAgentPassthroughHTTP(t, p, "/responses", true, false, true)
		})
	}
}

func testAgentPassthroughHTTP(t *testing.T, p account.Provider, path string, stream, tool, required bool) {
	ctx := t.Context()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	db, err := relational.OpenSQLite(ctx, filepath.Join(t.TempDir(), "retry.db"))
	must(err)
	defer db.Close()
	must(db.InitializeSchema(ctx))
	accounts := relational.NewAccountRepository(db)
	models := relational.NewModelRepository(db)
	audits := relational.NewAuditRepository(db)
	cipher, err := security.NewCipher(base64.StdEncoding.EncodeToString(make([]byte, 32)))
	must(err)
	enc, err := cipher.Encrypt("test-sso")
	must(err)
	c := account.Credential{Provider: p, Name: "fixture", SourceKey: "fixture", EncryptedAccessToken: enc, Enabled: true, AuthStatus: account.AuthStatusActive, MaxConcurrent: 1, ExpiresAt: time.Now().Add(time.Hour)}
	if p == account.ProviderConsole {
		c.AuthType = account.AuthTypeSSO
		c.ConsoleAPIKeyID = "11111111-2222-4333-8444-555555555555"
	} else {
		c.EncryptedRefreshToken = enc
	}
	c, _, err = accounts.UpsertByIdentity(ctx, c)
	must(err)
	must(models.UpsertDiscovered(ctx, p, []string{"grok-4.7"}))
	must(models.ReplaceAccountCapabilities(ctx, c.ID, []string{"grok-4.7"}, time.Now()))
	key, err := relational.NewClientKeyRepository(db).Create(ctx, clientkey.Key{Name: "fixture", Prefix: "test", SecretHash: strings.Repeat("f", 64), EncryptedSecret: enc, Enabled: true, RPMLimit: 120, MaxConcurrent: 4})
	must(err)

	var calls, checks atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/dpop/token" {
			agentTestToken(t, w, r)
			return
		}
		if !strings.HasSuffix(r.URL.Path, "/responses") {
			t.Errorf("unexpected upstream %q", r.URL.Path)
			w.WriteHeader(404)
			return
		}
		raw, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
			return
		}
		if bytes.Contains(raw, []byte("lookup_north")) {
			if bytes.Contains(raw, []byte("模拟界面")) {
				t.Error("client data in review")
			}
			checks.Add(1)
			agentTestReply(w, true, false, false)
			return
		}
		if !bytes.Contains(raw, []byte("模拟界面")) || !bytes.Contains(raw, []byte("apply_layout")) {
			t.Error("changed request")
		}
		calls.Add(1)
		if bytes.Contains(raw, []byte(`"tool_choice":"required"`)) != required {
			t.Error("gateway changed the tool requirement")
		}
		agentTestReply(w, stream, tool, path == "/chat/completions")
	}))
	defer upstream.Close()
	var adapter provider.Adapter
	if p == account.ProviderConsole {
		adapter = console.NewAdapter(console.Config{BaseURL: upstream.URL, SessionBaseURL: upstream.URL, TimeoutSeconds: 5}, egress.NewManager(relational.NewEgressRepository(db), cipher), cipher, nil)
	} else {
		adapter = cli.NewAdapter(cli.Config{BaseURL: upstream.URL, FallbackBaseURL: upstream.URL, ClientVersion: "2.0.15"}, cipher)
	}
	registry := provider.NewRegistry(adapter)
	sticky := memory.NewStickyStore()
	accountService := accountapp.NewService(accounts, audits, memory.NewDeviceSessionStore(), sticky, registry, cipher, nil)
	selector := gateway.NewSelector(accounts, memory.NewConcurrencyLimiter(), sticky, registry, time.Hour, time.Second, time.Minute)
	g := gateway.NewService(models, audits, accountService, keyapp.NewService(nil, nil, nil, 60, 4, nil), registry, selector, relational.NewResponseRepository(db), 4)
	g.ConfigureContinuationCheck("cooldown")
	router := gin.New()
	router.Use(func(gc *gin.Context) { gc.Set(middleware.ClientKey, key); gc.Set(middleware.RequestIDKey, "turn-1") })
	NewHandler(g, modelapp.NewService(models, accounts, accountService, registry), 1<<20).Register(router.Group("/v1"))
	body := agentTestRequest(p.ModelNamespace()+"/grok-4.7", path, stream)
	if required {
		body = strings.TrimSuffix(body, "}") + `,"tool_choice":"required"}`
	}
	req := httptest.NewRequest(http.MethodPost, "/v1"+path, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	if path == "/messages" {
		req.Header.Set("anthropic-version", "2023-06-01")
	}
	rr := httptest.NewRecorder()
	router.ServeHTTP(rr, req)
	out := rr.Body.String()
	if rr.Code != 200 || calls.Load() != 1 {
		t.Fatalf("status=%d calls=%d response=%.580s", rr.Code, calls.Load(), out)
	}
	if tool {
		if !strings.Contains(out, "apply_layout") || !strings.Contains(out, "merge_table_v2") || !strings.Contains(out, "layout") {
			t.Fatalf("missing tool arguments: %.580s", out)
		}
	} else {
		want := "我按官方改成表格。"
		switch {
		case path == "/chat/completions" && stream:
			want = "apply_layout: merge_table_v2"
		case path == "/chat/completions":
			want = "已按规范修改模拟界面"
		case !stream:
			want = "tool call apply_layout with layout is merge_table_v2"
		}
		if !strings.Contains(out, want) || strings.Contains(out, `"type":"function_call"`) || strings.Contains(out, `"type":"tool_use"`) || strings.Contains(out, `"finish_reason":"tool_calls"`) {
			t.Fatalf("prose lost or turned into a tool call: %.580s", out)
		}
	}
	rows, n, err := audits.List(ctx, 0, 10)
	must(err)
	if n != 1 || len(rows) != 1 {
		t.Fatalf("audits=%d", n)
	}
	r := rows[0]
	if r.RequestID != "turn-1" || r.AccountID == nil || *r.AccountID != c.ID || r.StatusCode != 200 || r.ErrorCode != "" || r.InputTokens != 32500 || r.OutputTokens-r.ReasoningTokens != 22 {
		t.Fatalf("unexpected delivery audit: %s %d %s %d/%d", r.RequestID, r.StatusCode, r.ErrorCode, r.InputTokens, r.OutputTokens)
	}
	// Start the worker after delivery, so cooling can only follow the separate check.
	pending := func() int {
		n, err := accounts.PendingContinuationRecoveries(ctx, "grok-4.7", time.Now().Add(2*time.Hour))
		must(err)
		return n
	}
	if pending() != 0 {
		t.Fatal("cooled on a single promise")
	}
	worker, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { defer close(done); _ = g.RunContinuationCheck(worker) }()
	defer func() { cancel(); <-done }()
	if !required {
		select {
		case <-time.After(75 * time.Millisecond):
		case <-done:
			t.Fatal("worker stopped early")
		}
		if checks.Load() != 0 || calls.Load() != 1 || pending() != 0 {
			t.Fatalf("unexpected retry, review or cooldown: calls=%d checks=%d pending=%d", calls.Load(), checks.Load(), pending())
		}
		return
	}
	until := time.Now().Add(2 * time.Second)
	for pending() == 0 && time.Now().Before(until) {
		time.Sleep(10 * time.Millisecond)
	}
	if checks.Load() != 1 || calls.Load() != 1 || pending() != 1 {
		t.Fatalf("calls=%d checks=%d pending=%d", calls.Load(), checks.Load(), pending())
	}
}

// Local Console token fixture. Bind a short-lived test token to the adapter's test key.
func agentTestToken(t *testing.T, w http.ResponseWriter, r *http.Request) {
	var v struct {
		JWK map[string]string `json:"jwk"`
	}
	if err := json.NewDecoder(r.Body).Decode(&v); err != nil {
		t.Error(err)
		w.WriteHeader(400)
		return
	}
	raw, _ := json.Marshal(v.JWK)
	digest := sha256.Sum256(raw)
	enc := base64.RawURLEncoding.EncodeToString
	claims, _ := json.Marshal(map[string]any{"sub": "test-user", "iat": time.Now().Unix(), "exp": time.Now().Add(5 * time.Minute).Unix(), "cnf": map[string]string{"jkt": enc(digest[:])}, "token_use": "dpop-bound"})
	tok := enc([]byte(`{"alg":"HS256","typ":"JWT"}`)) + "." + enc(claims) + ".dGVzdA"
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"access_token": tok, "token_type": "DPoP", "expires_in": 300})
}

func agentTestRequest(model, path string, stream bool) string {
	const prompt = "请修改模拟界面，调用 apply_layout，把布局设置成 merge_table_v2。"
	var payload string
	switch path {
	case "/responses":
		// Grok CLI wraps the request and returns the result of Read as a string.
		payload = `"store":false,"input":[
			{"role":"user","content":[{"type":"input_text","text":%q}]},
			{"type":"function_call","name":"Read","call_id":"read","arguments":"{}"},
			{"type":"function_call_output","call_id":"read","output":"Current layout: stacked."}
		],"tools":[{"type":"function","name":"Read"},{"type":"function","name":"apply_layout","parameters":{"type":"object","properties":{"layout":{"type":"string"}},"required":["layout"]}}]`
		return fmt.Sprintf(`{"model":%q,"stream":%t,`+payload+`}`, model, stream, "<user_query>\n"+prompt+"\n</user_query>")
	case "/chat/completions":
		payload = `"messages":[{"role":"user","content":%q}],"tools":[{"type":"function","function":{"name":"apply_layout","parameters":{"type":"object","properties":{"layout":{"type":"string"}},"required":["layout"]}}}]`
	case "/messages":
		payload = `"max_tokens":1024,"messages":[{"role":"user","content":%q}],"tools":[{"name":"apply_layout","input_schema":{"type":"object","properties":{"layout":{"type":"string"}},"required":["layout"]}}]`
	}
	return fmt.Sprintf(`{"model":%q,"stream":%t,`+payload+`}`, model, stream, prompt)
}

func agentTestReply(w http.ResponseWriter, stream, tool, chat bool) {
	promise := "我按官方改成表格。"
	reasoning := 0
	if chat && !tool && !stream {
		promise = "对比完了！已按规范修改模拟界面。"
		reasoning = 640
	} else if chat && !tool {
		promise = "```  \napply_layout: merge_table_v2  \n```"
		reasoning = 543
	} else if !stream && !tool {
		promise = "tool call apply_layout with layout is merge_table_v2"
		reasoning = 350
	}
	const args = `{"layout":"merge_table_v2"}`
	id := "miss"
	item := fmt.Sprintf(`{"id":"msg","type":"message","role":"assistant","status":"completed","content":[{"type":"output_text","text":%q}]}`, promise)
	if tool {
		reasoning = 230
		id = "ok"
		item = fmt.Sprintf(`{"type":"function_call","name":"apply_layout","call_id":"c","id":"fc","status":"completed","arguments":%q}`, args)
	}
	result := fmt.Sprintf(`{"id":%q,"object":"response","model":"grok-4.7","status":"completed","usage":{"input_tokens":32500,"output_tokens":%d,"total_tokens":%d,"output_tokens_details":{"reasoning_tokens":%d}},"output":[%s]}`, id, 22+reasoning, 32522+reasoning, reasoning, item)
	if !stream {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, result)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	send := func(v string) { _, _ = fmt.Fprintf(w, "data: %s\n\n", v); w.(http.Flusher).Flush() }
	send(fmt.Sprintf(`{"type":"response.created","response":{"id":%q,"model":"grok-4.7","status":"in_progress"}}`, id))
	if tool {
		send(`{"type":"response.output_item.added","output_index":0,"item":{"type":"function_call","id":"fc","call_id":"c","name":"apply_layout","arguments":""}}`)
		send(fmt.Sprintf(`{"type":"response.function_call_arguments.delta","item_id":"fc","output_index":0,"delta":%q}`, args))
	} else {
		send(`{"type":"response.output_item.added","output_index":0,"item":{"type":"message","role":"assistant","id":"msg","content":[]}}`)
		send(fmt.Sprintf(`{"type":"response.output_text.delta","output_index":0,"item_id":"msg","delta":%q}`, promise))
	}
	send(`{"type":"response.output_item.done","output_index":0,"item":` + item + "}")
	send(`{"type":"response.completed","response":` + result + "}")
	send("[DONE]")
}
