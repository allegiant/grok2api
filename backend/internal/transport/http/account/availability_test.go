package account

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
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
		{b + "&status=cooldown,continuationCooldown,modelCooldown,egressCooldown,teamLimit", 1, "future", "continuationCooldown"},
		{b + "&status=probing,review", 1, "due", "review"},
		{b + "&status=modelCooldown", 0, "", ""},
		{b + "&status=available&pageSize=1", 1, "usable", ""},
		{b + "&status=unavailable&sortBy=name&sortOrder=asc&pageSize=1&page=2", 2, "future", "continuationCooldown"},
		{b + "&status=unavailable&search=due", 1, "due", "review"},
		{b + "&sortBy=status&sortOrder=asc&pageSize=1", 3, "usable", ""},
		{c + "&status=available", 0, "", ""},
		{c + "&status=unavailable", 1, "held", "continuationCooldown"},
		{c + "&status=cooldown,continuationCooldown,modelCooldown,egressCooldown,teamLimit", 1, "held", "continuationCooldown"},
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
	for _, status := range []string{"cooldown,unknown", "cooldown,", "review,review", "available,cooldown"} {
		get(b+"&status="+status, 400, nil)
	}
	get("/accounts?provider=grok_web&status=probing,review", 400, nil)
}

func TestAccountGroupedStatusPagination(t *testing.T) {
	ctx := t.Context()
	db, err := relational.OpenSQLite(ctx, filepath.Join(t.TempDir(), "groups.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := db.InitializeSchema(ctx); err != nil {
		t.Fatal(err)
	}
	repo := relational.NewAccountRepository(db)
	svc := accountapp.NewService(repo, relational.NewAuditRepository(db), nil, nil, provider.NewRegistry(), nil, nil)
	groups := [][]string{
		{"active"},
		{"cooldown", "continuationCooldown", "modelCooldown", "egressCooldown", "teamLimit"},
		{"probing", "review"},
		{"waitingReset", "balance"},
		{"reauthRequired", "risk"},
		{"disabled", "unsupported", "outsidePool"},
	}
	states := map[uint64]domain.Availability{}
	for _, group := range groups {
		for _, reason := range group {
			auth := domain.AuthStatusActive
			if reason == "reauthRequired" {
				auth = domain.AuthStatusReauthRequired
			}
			v, _, err := repo.UpsertByIdentity(ctx, domain.Credential{
				Provider: domain.ProviderConsole, Name: reason, SourceKey: reason, EncryptedAccessToken: reason,
				Enabled: true, AuthStatus: auth, MaxConcurrent: 1,
			})
			if err != nil {
				t.Fatal(err)
			}
			switch reason {
			case "disabled":
				v.Enabled = false
				if _, err := repo.Update(ctx, v); err != nil {
					t.Fatal(err)
				}
			case "reauthRequired", "outsidePool": // Absent from selector snapshots.
			case "active":
				states[v.ID] = domain.Availability{Available: true}
			default:
				states[v.ID] = domain.Availability{Reason: reason}
			}
		}
	}
	router := gin.New()
	NewHandler(svc, nil).WithAvailability(func(context.Context, domain.Provider) (map[uint64]domain.Availability, error) {
		return states, nil
	}).Register(router.Group(""))
	const base = "/accounts?provider=grok_console&availabilityModel=grok-4.7&sortBy=status&sortOrder=asc"
	check := func(query string, total int, want ...string) {
		t.Helper()
		w := httptest.NewRecorder()
		router.ServeHTTP(w, httptest.NewRequest(http.MethodGet, base+query, nil))
		var body struct {
			Data struct {
				Total int
				Items []accountResponse
			}
		}
		if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &body) != nil || body.Data.Total != total {
			t.Fatalf("%s: %d total=%d, want %d", query, w.Code, body.Data.Total, total)
		}
		for i, item := range body.Data.Items {
			if i >= len(want) || item.Name != want[i] || item.Availability == nil ||
				(item.Name != "active" && item.Availability.Reason != item.Name) {
				t.Fatalf("%s: row %d got %s (%+v), want %v", query, i, item.Name, item.Availability, want)
			}
		}
		if len(body.Data.Items) != len(want) {
			t.Fatalf("%s: got %d items, want %v", query, len(body.Data.Items), want)
		}
	}
	check("&status="+strings.Join(groups[0], ","), 1, "active")
	cooling := "&status=" + strings.Join(groups[1], ",")
	check(cooling+"&pageSize=2&page=2", 5, "cooldown", "egressCooldown")
	check(cooling+"&search=team", 1, "teamLimit")
	check("&status="+strings.Join(groups[2], ","), 2, "review", "probing")
	check("&status="+strings.Join(groups[3], ","), 2, "waitingReset", "balance")
	check("&status="+strings.Join(groups[4], ","), 2, "risk", "reauthRequired")
	check("&status="+strings.Join(groups[5], ","), 3, "disabled", "unsupported", "outsidePool")
}

func TestAccountAvailabilityWebWeeklyWindowWins(t *testing.T) {
	item := accountResponse{Enabled: true, AuthStatus: "active", WebTier: "super", QuotaWindows: []quotaWindowResponse{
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

func TestWebBasicAvailabilityRequiresAllProductsLimited(t *testing.T) {
	now := time.Now().UTC()
	future := now.Add(time.Minute)
	item := accountResponse{Enabled: true, AuthStatus: "active", WebTier: "basic", QuotaWindows: []quotaWindowResponse{
		{Mode: "weekly"}, {Mode: "fast", ResetAt: &future}, {Mode: "video_720p", ResetAt: &now},
	}, WebProducts: []webProductResponse{{Mode: "image_pro", RetryAt: &future}}}
	if a := webAvailability(item, now); !a.Available {
		t.Fatalf("unknown video must remain eligible: %+v", a)
	}
	item.WebProducts = append(item.WebProducts, webProductResponse{Mode: "video_720p", RetryAt: &future})
	if a := webAvailability(item, now); a.Available || a.Reason != "waitingReset" {
		t.Fatalf("all limited: %+v", a)
	}
	if a := webAvailability(item, future); !a.Available {
		t.Fatalf("retry due: %+v", a)
	}
}
