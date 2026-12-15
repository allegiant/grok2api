package provider

import (
	"context"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
)

// CursorMergeStatus is the upstream account-unification state. Known is false
// when the upstream session omits cursorMerged, which is treated as not merged
// by the migration assistant.
type CursorMergeStatus struct {
	Merged bool
	Known  bool
}

// CursorMergeStatusAdapter reads the upstream Cursor unification state without
// changing the account. It is intentionally separate from DashboardQuotaAdapter
// because status checks must also work when the account is not yet merged.
type CursorMergeStatusAdapter interface {
	ReadCursorMergeStatus(context.Context, account.Credential) (CursorMergeStatus, error)
}
