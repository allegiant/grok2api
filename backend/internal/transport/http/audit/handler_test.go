package audit

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	auditapp "github.com/chenyme/grok2api/backend/internal/application/audit"
	auditdomain "github.com/chenyme/grok2api/backend/internal/domain/audit"
	"github.com/chenyme/grok2api/backend/internal/domain/clientkey"
	"github.com/chenyme/grok2api/backend/internal/infra/persistence/relational"
	"github.com/gin-gonic/gin"
)

func TestAuditDetailReturnsCompleteTextAndBinaryBodies(t *testing.T) {
	gin.SetMode(gin.TestMode)
	ctx := context.Background()
	database, err := relational.OpenSQLite(ctx, filepath.Join(t.TempDir(), "audit-handler.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	if err := database.InitializeSchema(ctx); err != nil {
		t.Fatal(err)
	}
	repository := relational.NewAuditRepository(database)
	now := time.Now().UTC()
	status := http.StatusBadGateway
	if err := repository.Create(ctx, auditdomain.Record{
		EventID: "evt_audit_handler_0001", RequestID: "request-detail", ClientKeyID: 1, ModelRouteID: 1, StatusCode: status, CreatedAt: now,
		Attempts: []auditdomain.Attempt{
			{Number: 1, Source: auditdomain.AttemptSourceUpstreamHTTP, Stage: "upstream_response", StartedAt: now, UpstreamStatusCode: &status, ResponseHeaders: http.Header{"Content-Type": {"application/json"}}, ResponseBody: []byte(`{"error":"complete"}`), ResponseBodyTruncated: true},
			{Number: 2, Source: auditdomain.AttemptSourceUpstreamHTTP, Stage: "upstream_response", StartedAt: now, UpstreamStatusCode: &status, ResponseHeaders: http.Header{}, ResponseBody: []byte{0x00, 0xff, 0x01}},
		},
	}); err != nil {
		t.Fatal(err)
	}
	service := auditapp.NewService(repository, slog.Default(), 8, 4, time.Second)
	router := gin.New()
	NewHandler(service).Register(router.Group("/api/admin/v1"))

	recorder := httptest.NewRecorder()
	router.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/api/admin/v1/request-audits/1", nil))
	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", recorder.Code, recorder.Body.String())
	}
	var payload struct {
		Data struct {
			Audit struct {
				AttemptCount int `json:"attemptCount"`
			} `json:"audit"`
			Attempts []struct {
				ResponseBody          string `json:"responseBody"`
				ResponseBodyEncoding  string `json:"responseBodyEncoding"`
				ResponseBodyTruncated bool   `json:"responseBodyTruncated"`
			} `json:"attempts"`
		} `json:"data"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &payload); err != nil {
		t.Fatal(err)
	}
	if payload.Data.Audit.AttemptCount != 2 || len(payload.Data.Attempts) != 2 {
		t.Fatalf("payload = %#v", payload)
	}
	if payload.Data.Attempts[0].ResponseBodyEncoding != "utf8" || payload.Data.Attempts[0].ResponseBody != `{"error":"complete"}` || !payload.Data.Attempts[0].ResponseBodyTruncated {
		t.Fatalf("text body = %#v", payload.Data.Attempts[0])
	}
	if payload.Data.Attempts[1].ResponseBodyEncoding != "base64" || payload.Data.Attempts[1].ResponseBody != base64.StdEncoding.EncodeToString([]byte{0x00, 0xff, 0x01}) {
		t.Fatalf("binary body = %#v", payload.Data.Attempts[1])
	}

	missing := httptest.NewRecorder()
	router.ServeHTTP(missing, httptest.NewRequest(http.MethodGet, "/api/admin/v1/request-audits/999", nil))
	if missing.Code != http.StatusNotFound {
		t.Fatalf("missing status = %d, body = %s", missing.Code, missing.Body.String())
	}
}

func TestRequestAuditQuotaWaitAndSystemProbeViews(t *testing.T) {
	ctx := context.Background()
	db, err := relational.OpenSQLite(ctx, filepath.Join(t.TempDir(), "quota-wait.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.InitializeSchema(ctx); err != nil {
		t.Fatal(err)
	}
	repo := relational.NewAuditRepository(db)
	keys := relational.NewClientKeyRepository(db)
	// A customer can choose the same display name as the guard. Only the reserved identity identifies it.
	const name = "[system] Egress Quality Guard"
	createKey := func(prefix, kind string) uint64 {
		t.Helper()
		key, err := keys.Create(ctx, clientkey.Key{
			Name: name, Prefix: prefix, InternalKind: kind, SecretHash: strings.Repeat(prefix[:1], 64), EncryptedSecret: "fixture",
			ProviderScope: clientkey.ProviderScopeBuild, TierScope: clientkey.TierScopeAll, Enabled: kind == "",
		})
		if err != nil {
			t.Fatal(err)
		}
		return key.ID
	}
	clientID := createKey("client-test", "")
	guardID := createKey("guard-test", clientkey.InternalKindQualityGuard)
	now := time.Now().UTC().Add(-time.Minute)
	status := http.StatusTooManyRequests
	const quotaCode = "upstream_quota_exhausted"
	local := auditdomain.Attempt{Number: 1, Source: auditdomain.AttemptSourceCredential, Stage: "quota_exhausted", StartedAt: now}
	upstream := auditdomain.Attempt{Number: 1, Source: auditdomain.AttemptSourceUpstreamHTTP, Stage: "upstream_response", UpstreamStatusCode: &status, StartedAt: now}
	afterUpstream := local
	afterUpstream.Number = 2
	records := []auditdomain.Record{
		{RequestID: "local", StatusCode: status, ErrorCode: quotaCode, Attempts: []auditdomain.Attempt{local}},
		{RequestID: "quality_probe_deferred", ClientKeyID: guardID, StatusCode: status, ErrorCode: "upstream_cooling"},
		{RequestID: "quality_customer", StatusCode: status, ErrorCode: "upstream_rate_limited", Attempts: []auditdomain.Attempt{upstream}},
		{RequestID: "retried", StatusCode: status, ErrorCode: quotaCode, Attempts: []auditdomain.Attempt{upstream, afterUpstream}},
		{RequestID: "legacy-local", StatusCode: status, ErrorCode: quotaCode},
		{RequestID: "quality_probe_wait", ClientKeyID: guardID, StatusCode: status, ErrorCode: quotaCode},
		{RequestID: "cooling", StatusCode: status, ErrorCode: "upstream_cooling"},
		{RequestID: "healthy", ClientKeyID: 999, StatusCode: http.StatusOK, OutputTokens: 5},
		{RequestID: "probe-ok", ClientKeyID: guardID, StatusCode: http.StatusOK, OutputTokens: 12},
	}
	for i := range records {
		if records[i].ClientKeyID == 0 {
			records[i].ClientKeyID = clientID
		}
		records[i].ClientKeyName, records[i].ModelRouteID = name, 1
		records[i].CreatedAt = now.Add(-time.Duration(i) * time.Second)
	}
	if err := repo.CreateBatch(ctx, records); err != nil {
		t.Fatal(err)
	}
	router := gin.New()
	NewHandler(auditapp.NewService(repo, slog.Default(), 8, 4, time.Second)).Register(router.Group(""))
	get := func(path string, data any) {
		t.Helper()
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("GET %s: %d %s", path, rec.Code, rec.Body.String())
		}
		envelope := struct{ Data any }{Data: data}
		if err := json.Unmarshal(rec.Body.Bytes(), &envelope); err != nil {
			t.Fatal(err)
		}
	}
	for _, tt := range []struct {
		query string
		want  []string
	}{
		{"&localQuotaWait=hide", []string{"quality_probe_deferred", "quality_customer", "retried", "cooling", "healthy", "probe-ok"}},
		{"&localQuotaWait=only", []string{"local", "legacy-local", "quality_probe_wait"}},
		{"", []string{"local", "quality_probe_deferred", "quality_customer", "retried", "legacy-local", "quality_probe_wait", "cooling", "healthy", "probe-ok"}},
		{"&qualityProbe=hide&localQuotaWait=hide", []string{"quality_customer", "retried", "cooling", "healthy"}},
		{"&qualityProbe=hide&status=4xx&localQuotaWait=hide", []string{"quality_customer", "retried", "cooling"}},
		{"&qualityProbe=hide&localQuotaWait=only", []string{"local", "legacy-local"}},
		{"&qualityProbe=only", []string{"quality_probe_deferred", "quality_probe_wait", "probe-ok"}},
		{"&qualityProbe=only&status=4xx", []string{"quality_probe_deferred", "quality_probe_wait"}},
		{"&qualityProbe=only&localQuotaWait=only", []string{"quality_probe_wait"}},
	} {
		var ids []string
		path := "/request-audits?pagination=cursor&pageSize=2" + tt.query
		cursor := ""
		for {
			var page struct {
				Items      []auditResponse
				HasMore    bool
				NextCursor string
			}
			get(path+"&cursor="+url.QueryEscape(cursor), &page)
			for _, item := range page.Items {
				ids = append(ids, item.RequestID)
			}
			if !page.HasMore {
				break
			}
			if len(page.Items) != 2 || page.NextCursor == "" || page.NextCursor == cursor || len(ids) >= len(records) {
				t.Fatalf("invalid page for %q: %+v", tt.query, page)
			}
			cursor = page.NextCursor
		}
		if !slices.Equal(ids, tt.want) {
			t.Fatalf("list %q = %v, want %v", tt.query, ids, tt.want)
		}
		var page struct {
			Items []auditResponse
			Total int
		}
		get("/request-audits?page=1&pageSize=2"+tt.query, &page)
		var firstPage []string
		for _, item := range page.Items {
			firstPage = append(firstPage, item.RequestID)
		}
		if page.Total != len(tt.want) || !slices.Equal(firstPage, tt.want[:min(len(tt.want), 2)]) {
			t.Fatalf("offset list %q = %v of %d, want %v", tt.query, firstPage, page.Total, tt.want)
		}
		var summary summaryResponse
		get("/request-audits/summary?period=24h"+tt.query, &summary)
		var successes, outputTokens int64
		for _, record := range records {
			if record.StatusCode == http.StatusOK && slices.Contains(tt.want, record.RequestID) {
				successes++
				outputTokens += record.OutputTokens
			}
		}
		total := int64(len(tt.want))
		if summary.Usage.Requests != total || summary.Usage.SuccessfulRequests != successes || summary.Usage.FailedRequests != total-successes || summary.Usage.OutputTokens != outputTokens {
			t.Fatalf("summary %q = %+v, want %d requests, %d successes, %d output tokens", tt.query, summary.Usage, total, successes, outputTokens)
		}
	}
}

func TestReasoningUsagePresenceInAuditJSON(t *testing.T) {
	yes, no := true, false
	for _, flag := range []*bool{nil, &no, &yes} {
		data, err := json.Marshal(newAuditResponse(auditdomain.Record{
			Operation: auditdomain.OperationResponses, ReasoningTokensReported: flag,
		}))
		if err != nil {
			t.Fatal(err)
		}
		var fields map[string]any
		if err := json.Unmarshal(data, &fields); err != nil {
			t.Fatal(err)
		}
		value, exists := fields["reasoningTokensReported"]
		if exists != (flag != nil) || (flag != nil && value != *flag) || fields["reasoningTokens"] != float64(0) {
			t.Fatalf("invalid reasoning usage: %s", data)
		}
	}
}

func TestAuditResponseDerivesOutputThroughput(t *testing.T) {
	firstTokenMS := int64(250)
	response := newAuditResponse(auditdomain.Record{ClientIP: "203.0.113.8", StatusCode: http.StatusOK, Streaming: true, ReasoningEffort: "high", FirstTokenMS: &firstTokenMS, DurationMS: 1250, OutputTokens: 80})
	if response.ClientIP != "203.0.113.8" || response.ReasoningEffort != "high" || response.FirstTokenMS == nil || *response.FirstTokenMS != 250 || response.OutputTokensPerSecond == nil || *response.OutputTokensPerSecond != 80 {
		t.Fatalf("response = %#v", response)
	}

	unmeasured := newAuditResponse(auditdomain.Record{DurationMS: 1250, OutputTokens: 80})
	if unmeasured.OutputTokensPerSecond != nil {
		t.Fatalf("unmeasured throughput = %v", *unmeasured.OutputTokensPerSecond)
	}

	lateFirst := int64(19763)
	late := newAuditResponse(auditdomain.Record{StatusCode: http.StatusOK, Streaming: true, FirstTokenMS: &lateFirst, DurationMS: 19827, OutputTokens: 1511, ReasoningTokens: 1400})
	if late.OutputTokensPerSecond == nil || *late.OutputTokensPerSecond != float64(1511)*1000/19827 {
		t.Fatalf("late first-token throughput = %#v", late)
	}
	burstFirst := int64(10000)
	burst := newAuditResponse(auditdomain.Record{StatusCode: http.StatusOK, Streaming: true, FirstTokenMS: &burstFirst, DurationMS: 10100, OutputTokens: 2000})
	if burst.OutputTokensPerSecond == nil || *burst.OutputTokensPerSecond != 20000 {
		t.Fatalf("no-reasoning burst throughput = %#v", burst)
	}
}

func TestBufferedToolThroughput(t *testing.T) {
	buffered, live := true, false
	for _, tc := range []struct {
		name            string
		first, duration int64
		buffered        *bool
		show            bool
	}{
		{"legacy first example", 1324, 1325, nil, false},
		{"legacy second example", 1536, 1537, nil, false},
		{"same millisecond", 886, 886, &buffered, false},
		{"delayed replay", 3775, 3810, &buffered, false},
		{"measured live burst", 1324, 1325, &live, true},
		{"normal stream", 500, 1500, nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			row := auditdomain.Record{Provider: "grok_build", Operation: auditdomain.OperationResponses, StatusCode: 200, Streaming: true,
				FirstTokenMS: &tc.first, DurationMS: tc.duration, OutputTokens: 28, BufferedToolCall: tc.buffered}
			got := newAuditResponse(row)
			if (got.OutputTokensPerSecond != nil) != tc.show || got.FirstTokenMS == nil || *got.FirstTokenMS != tc.first || got.DurationMS != tc.duration || got.OutputTokens != 28 {
				t.Fatalf("unexpected speed or usage: %+v", got)
			}
		})
	}
}

func TestQualityGuardAuditListMarksOwnProbeWithoutExposingKeyIdentity(t *testing.T) {
	gin.SetMode(gin.TestMode)
	ctx := context.Background()
	database, err := relational.OpenSQLite(ctx, filepath.Join(t.TempDir(), "quality-guard-audit.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	if err := database.InitializeSchema(ctx); err != nil {
		t.Fatal(err)
	}
	repository := relational.NewAuditRepository(database)
	now := time.Now().UTC()
	if err := repository.CreateBatch(ctx, []auditdomain.Record{
		{RequestID: "guard-probe", ClientKeyID: 7, ClientKeyName: "secret-guard-name", ModelRouteID: 1, Provider: "grok_build", StatusCode: 200, CreatedAt: now},
		{RequestID: "user-request", ClientKeyID: 8, ClientKeyName: "secret-user-name", ModelRouteID: 1, Provider: "grok_build", StatusCode: 200, CreatedAt: now.Add(-time.Second)},
	}); err != nil {
		t.Fatal(err)
	}
	service := auditapp.NewService(repository, slog.Default(), 8, 4, time.Second)
	router := gin.New()
	NewQualityGuardHandler(service, 7).RegisterQualityGuard(router.Group(""))
	recorder := httptest.NewRecorder()
	router.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/request-audits?pageSize=20", nil))
	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", recorder.Code, recorder.Body.String())
	}
	body := recorder.Body.String()
	if !strings.Contains(body, `"requestId":"guard-probe","qualityProbe":true`) || !strings.Contains(body, `"requestId":"user-request","qualityProbe":false`) {
		t.Fatalf("probe markers missing: %s", body)
	}
	if strings.Contains(body, "clientKeyId") || strings.Contains(body, "clientKeyName") || strings.Contains(body, "secret-") {
		t.Fatalf("client key identity leaked: %s", body)
	}
}

func TestAuditResponseExplainsBillingWithoutChangingStoredTotal(t *testing.T) {
	estimated := newAuditResponse(auditdomain.Record{
		InputTokens: 100, CachedInputTokens: 20, OutputTokens: 50, ContextInputTokens: 100,
		EstimatedCostInUSDTicks: 1_840_000, PricingModel: "grok-build-0.1", PricingVersion: auditdomain.OfficialPricingAsOf,
	})
	if estimated.Billing == nil || estimated.Billing.Source != "official" || estimated.Billing.Method != "official_rates" || estimated.Billing.TotalInUSDTicks != 1_840_000 || len(estimated.Billing.Components) != 3 {
		t.Fatalf("estimated billing = %#v", estimated.Billing)
	}
	if estimated.Billing.Components[0].Kind != "uncached_input" || estimated.Billing.Components[1].Kind != "output" || estimated.Billing.Components[2].Kind != "cached_input" {
		t.Fatalf("billing component order = %#v", estimated.Billing.Components)
	}
	var componentTotal int64
	for _, component := range estimated.Billing.Components {
		componentTotal += component.SubtotalInUSDTicks
	}
	if componentTotal != estimated.Billing.TotalInUSDTicks {
		t.Fatalf("component total = %d, billing = %#v", componentTotal, estimated.Billing)
	}

	upstream := newAuditResponse(auditdomain.Record{CostInUSDTicks: 2_500_000})
	if upstream.Billing == nil || upstream.Billing.Source != "upstream" || upstream.Billing.Method != "upstream_reported" || upstream.Billing.TotalInUSDTicks != 2_500_000 || len(upstream.Billing.Components) != 0 {
		t.Fatalf("upstream billing = %#v", upstream.Billing)
	}

	historical := newAuditResponse(auditdomain.Record{
		InputTokens: 100, CachedInputTokens: 20, OutputTokens: 50,
		EstimatedCostInUSDTicks: 1_840_000, PricingModel: "grok-build-0.1", PricingVersion: "2026-07-11",
	})
	if historical.Billing == nil || historical.Billing.Method != "stored_estimate" || len(historical.Billing.Components) != 0 || historical.Billing.TotalInUSDTicks != 1_840_000 {
		t.Fatalf("historical billing = %#v", historical.Billing)
	}
}

func TestDegradeAccountsListsHardHitsAndRejectsUnknownWindow(t *testing.T) {
	gin.SetMode(gin.TestMode)
	ctx := context.Background()
	database, err := relational.OpenSQLite(ctx, filepath.Join(t.TempDir(), "degrade-handler.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	if err := database.InitializeSchema(ctx); err != nil {
		t.Fatal(err)
	}
	repo := relational.NewAuditRepository(database)
	now := time.Now().UTC()
	first := int64(100)
	accountID := uint64(11)
	if err := repo.Create(ctx, auditdomain.Record{
		RequestID: "degrade-hard", ClientKeyID: 1, ModelRouteID: 1, Provider: "grok_build", AccountID: &accountID, AccountName: "noisy",
		EgressNodeName: "edge-1", StatusCode: 200, Streaming: true, OutputTokens: 2000, FirstTokenMS: &first, DurationMS: 1100, CreatedAt: now.Add(-time.Minute),
	}); err != nil {
		t.Fatal(err)
	}
	router := gin.New()
	NewHandler(auditapp.NewService(repo, slog.Default(), 8, 4, time.Second)).Register(router.Group("/api/admin/v1"))

	ok := httptest.NewRecorder()
	router.ServeHTTP(ok, httptest.NewRequest(http.MethodGet, "/api/admin/v1/request-audits/degrade-accounts?window=24h&softTPS=500&hardTPS=1000&failClosed=false&page=1&pageSize=20", nil))
	if ok.Code != http.StatusOK || !strings.Contains(ok.Body.String(), `"id":"11"`) || !strings.Contains(ok.Body.String(), `"hard":1`) ||
		!strings.Contains(ok.Body.String(), `"found":false`) || !strings.Contains(ok.Body.String(), `"deleted":1`) ||
		!strings.Contains(ok.Body.String(), `"accountPage":{"page":1,"pageSize":20,"total":1,"hasMore":false}`) {
		t.Fatalf("status=%d body=%s", ok.Code, ok.Body.String())
	}

	bad := httptest.NewRecorder()
	router.ServeHTTP(bad, httptest.NewRequest(http.MethodGet, "/api/admin/v1/request-audits/degrade-accounts?window=3h", nil))
	if bad.Code != http.StatusBadRequest || !strings.Contains(bad.Body.String(), "invalidAuditPeriod") {
		t.Fatalf("bad window status=%d body=%s", bad.Code, bad.Body.String())
	}
}
