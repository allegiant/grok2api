package gateway

import (
	"context"
	"testing"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
)

func TestSelectionSessionSegmentedInspectionRanks(t *testing.T) {
	for _, tc := range []struct {
		name      string
		ranks     inspectionRanks
		excluded  map[uint64]bool
		stale     uint64
		priority  map[uint64]int
		want      uint64
		segmented bool
	}{
		{name: "healthy outside first window", ranks: inspectionRanks{91: 1}, want: 91},
		{name: "all first window suspect", ranks: inspectionRanks{1: -1, 2: -1, 3: -1, 4: -1, 5: -1, 6: -1, 7: -1, 8: -1}, want: 9},
		{name: "excluded healthy fallback", ranks: inspectionRanks{1: 2, 91: 1}, excluded: map[uint64]bool{1: true}, want: 91},
		{name: "explicit priority", ranks: inspectionRanks{91: 1}, priority: map[uint64]int{4: 11}, want: 4},
		{name: "no ranks", want: 1, segmented: true},
		{name: "neutral", ranks: inspectionRanks{91: 0}, want: 1, segmented: true},
		{name: "other provider", ranks: inspectionRanks{999: 1}, want: 1, segmented: true},
		{name: "ranked account excluded", ranks: inspectionRanks{1: 1}, excluded: map[uint64]bool{1: true}, want: 2, segmented: true},
		{name: "ranked credential stale", ranks: inspectionRanks{1: -1}, stale: 1, want: 2, segmented: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			selector := newSegmentedActiveTestSelector(101, newSegmentedSelectiveLimiter(), tc.priority)
			selector.UpdateSegmentedSelector(true, 100, 8)
			session, err := selector.beginSelectionSession(t.Context(), account.ProviderBuild, 0, "model", "", "", nil, false)
			if err != nil {
				t.Fatal(err)
			}
			if tc.stale != 0 {
				session.markCandidateStale(tc.stale)
			}
			ctx := context.WithValue(t.Context(), inspectionRanksKey{}, tc.ranks)
			lease, err := session.Acquire(ctx, tc.excluded, false)
			if err != nil {
				t.Fatal(err)
			}
			defer lease.Release()
			if lease.Credential.ID != tc.want {
				t.Fatalf("selected account = %d, want %d", lease.Credential.ID, tc.want)
			}
			if moved := activeSegmentedCursorCount(selector) != 0; moved != tc.segmented {
				t.Fatalf("segmented cursor moved = %t, want %t", moved, tc.segmented)
			}
		})
	}
}

func TestSelectionSessionInspectionRanksKeepStickyAccount(t *testing.T) {
	selector := newSegmentedActiveTestSelector(100, newSegmentedSelectiveLimiter(), nil)
	selector.UpdateSegmentedSelector(true, 100, 8)
	for _, ranks := range []inspectionRanks{{91: 1}, {1: 1, 91: -1}} {
		session, err := selector.beginSelectionSession(t.Context(), account.ProviderBuild, 0, "model", "", "bound-tool-session", nil, false)
		if err != nil {
			t.Fatal(err)
		}
		lease, err := session.Acquire(context.WithValue(t.Context(), inspectionRanksKey{}, ranks), nil, false)
		if err != nil {
			t.Fatal(err)
		}
		selected := lease.Credential.ID
		lease.Release()
		if selected != 91 {
			t.Fatalf("selected account = %d, want 91", selected)
		}
	}
}
