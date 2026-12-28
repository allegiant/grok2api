package account

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	accountapp "github.com/chenyme/grok2api/backend/internal/application/account"
	"github.com/chenyme/grok2api/backend/internal/application/gateway"
	domain "github.com/chenyme/grok2api/backend/internal/domain/account"
	"github.com/chenyme/grok2api/backend/internal/infra/persistence/relational"
	"github.com/chenyme/grok2api/backend/internal/infra/provider"
	"github.com/chenyme/grok2api/backend/internal/infra/runtime/memory"
	"github.com/gin-gonic/gin"
)

func TestAccountAvailabilityListAndSummary(t *testing.T) {
	ctx := t.Context()
	db, err := relational.OpenSQLite(ctx, filepath.Join(t.TempDir(), "accounts.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := db.InitializeSchema(ctx); err != nil {
		t.Fatal(err)
	}
	repo := relational.NewAccountRepository(db)
	repo.SetContinuationRecoveryEnabled(true)
	audits := relational.NewAuditRepository(db)
	registry := provider.NewRegistry()
	service := accountapp.NewService(repo, audits, nil, nil, registry, nil, nil)
	selector := gateway.NewSelector(repo, memory.NewConcurrencyLimiter(), memory.NewStickyStore(), registry, time.Hour, time.Second, time.Minute)
	gw := gateway.NewService(nil, audits, service, nil, registry, selector, nil, 1)
	router := gin.New()
	NewHandler(service, nil).WithAvailability(gw.AccountAvailability).Register(router.Group(""))
	seed := func(p domain.Provider, name string, due time.Time) {
		t.Helper()
		v, _, err := repo.UpsertByIdentity(ctx, domain.Credential{
			Provider: p, Name: name, SourceKey: name, EncryptedAccessToken: name, Enabled: true,
			AuthStatus: domain.AuthStatusActive, ExpiresAt: time.Now().Add(time.Hour), MaxConcurrent: 1,
		})
		if err != nil {
			t.Fatal(err)
		}
		if !due.IsZero() {
			ok, err := repo.StartContinuationRecovery(ctx, domain.ContinuationRecovery{
				AccountID: v.ID, Provider: p, UpstreamModel: "grok-4.7", NextProbeAt: due,
			})
			if !ok || err != nil {
				t.Fatalf("hold: %v, %v", ok, err)
			}
		}
	}
	seed(domain.ProviderBuild, "usable", time.Time{})
	seed(domain.ProviderBuild, "due", time.Now().Add(-time.Hour))
	seed(domain.ProviderBuild, "future", time.Now().Add(time.Hour))
	seed(domain.ProviderConsole, "held", time.Now().Add(time.Hour))
	seed(domain.ProviderWeb, "web", time.Time{})
	get := func(path string, want int, dst any) {
		t.Helper()
		w := httptest.NewRecorder()
		router.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
		if w.Code != want {
			t.Fatalf("%s: %d %s", path, w.Code, w.Body.String())
		}
		if dst != nil {
			var body struct{ Data json.RawMessage }
			if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
				t.Fatal(err)
			}
			if err := json.Unmarshal(body.Data, dst); err != nil {
				t.Fatal(err)
			}
		}
	}
	var summary struct {
		Providers map[string]struct {
			Available      int
			ModelAvailable *int
			StatusCounts   map[string]int
		}
	}
	get("/accounts/summary?availabilityModel=grok-4.7", 200, &summary)
	build, console, web := summary.Providers["grok_build"], summary.Providers["grok_console"], summary.Providers["grok_web"]
	if build.Available != 3 || build.ModelAvailable == nil || *build.ModelAvailable != 1 ||
		console.ModelAvailable == nil || *console.ModelAvailable != 0 || web.ModelAvailable != nil || web.Available != 1 {
		t.Fatalf("summary: %+v", summary)
	}
	if build.StatusCounts["active"] != 1 || build.StatusCounts["review"] != 1 || build.StatusCounts["continuationCooldown"] != 1 || console.StatusCounts["continuationCooldown"] != 1 || web.StatusCounts["active"] != 1 {
		t.Fatalf("counts %+v", summary)
	}
	const b = "/accounts?provider=grok_build&availabilityModel=grok-4.7"
	const c = "/accounts?provider=grok_console&availabilityModel=grok-4.7"
	for _, test := range []struct {
		url          string
		total        int
		name, reason string
	}{
		{b + "&status=active", 1, "usable", ""},
		{b + "&status=review", 1, "due", "review"},
		{b + "&status=continuationCooldown", 1, "future", "continuationCooldown"},
		{b + "&status=modelCooldown", 0, "", ""},
		{b + "&status=available&pageSize=1", 1, "usable", ""},
		{b + "&status=unavailable&sortBy=name&sortOrder=asc&pageSize=1&page=2", 2, "future", "continuationCooldown"},
		{b + "&status=unavailable&search=due", 1, "due", "review"},
		{b + "&sortBy=status&sortOrder=asc&pageSize=1", 3, "usable", ""},
		{c + "&status=available", 0, "", ""},
		{c + "&status=unavailable", 1, "held", "continuationCooldown"},
		{"/accounts?provider=grok_web&status=available", 1, "web", ""},
		{"/accounts?provider=grok_web&status=unavailable", 0, "", ""},
		{"/accounts?provider=grok_build&status=active", 3, "", ""},
	} {
		var page struct {
			Total int
			Items []accountResponse
		}
		get(test.url, 200, &page)
		if page.Total != test.total {
			t.Fatalf("%s total=%d", test.url, page.Total)
		}
		if test.name == "" {
			continue
		}
		if len(page.Items) != 1 || page.Items[0].Name != test.name {
			t.Fatalf("wrong page for %s: %v", test.url, page.Items)
		}
		a := page.Items[0].Availability
		if a == nil || a.Available != (test.reason == "") || a.Reason != test.reason || (a.Until != nil) != (a.Reason == "continuationCooldown") {
			t.Fatalf("%s state=%+v", test.url, a)
		}
	}
	get("/accounts?provider=grok_build&availabilityModel=invalid", 400, nil)
}

func TestAccountAvailabilityWebWeeklyWindowWins(t *testing.T) {
	item := accountResponse{Enabled: true, AuthStatus: "active", QuotaWindows: []quotaWindowResponse{
		{Mode: "weekly", Remaining: 0}, {Mode: "daily", Remaining: 100},
	}}
	if a := webAvailability(item, time.Now()); a.Available || a.Reason != "waitingReset" {
		t.Fatalf("weekly exhausted: %+v", a)
	}
	item.QuotaWindows[0].Remaining, item.QuotaWindows[1].Remaining = 10, 0
	if a := webAvailability(item, time.Now()); !a.Available {
		t.Fatalf("weekly available: %+v", a)
	}
}
