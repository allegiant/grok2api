package account

import (
	"context"
	"errors"
	"fmt"
	"sync"

	accountdomain "github.com/chenyme/grok2api/backend/internal/domain/account"
	"github.com/chenyme/grok2api/backend/internal/infra/provider"
	"github.com/chenyme/grok2api/backend/internal/pkg/batch"
)

type CursorMergeOutcome string

const (
	CursorMergeOutcomeMerged   CursorMergeOutcome = "merged"
	CursorMergeOutcomeUnmerged CursorMergeOutcome = "unmerged"
	CursorMergeOutcomeFailed   CursorMergeOutcome = "failed"
)

// CursorMergeItemResult is a non-mutating diagnostic result for one Web SSO.
// It never contains the SSO token or any upstream session material.
type CursorMergeItemResult struct {
	AccountID uint64
	Name      string
	Email     string
	Outcome   CursorMergeOutcome
	Reason    string
}

type CursorMergeItemObserver func(item CursorMergeItemResult) error

type CursorMergeCheckResult struct {
	Merged      int
	Unmerged    int
	Failed      int
	MergedIDs   []uint64
	UnmergedIDs []uint64
}

// CheckCursorMergeWithProgress reads the upstream Cursor unification state for
// selected or all enabled Web accounts. It deliberately performs no account
// mutation and does not follow the interactive cursor.com/unify flow.
func (s *Service) CheckCursorMergeWithProgress(ctx context.Context, ids []uint64, all bool, progress BatchProgressObserver, observer CursorMergeItemObserver) (CursorMergeCheckResult, error) {
	if all == (len(ids) > 0) {
		return CursorMergeCheckResult{}, invalidInput("必须明确选择全部账号或提供非空账号 ID")
	}
	if s.providers == nil {
		return CursorMergeCheckResult{}, fmt.Errorf("Provider 注册表未初始化")
	}
	if all {
		var err error
		ids, err = s.accounts.ListEnabledAccountIDs(ctx, accountdomain.ProviderWeb, false)
		if err != nil {
			return CursorMergeCheckResult{}, err
		}
	} else {
		var err error
		ids, err = normalizeBatchIDs(ids)
		if err != nil {
			return CursorMergeCheckResult{}, err
		}
	}
	if len(ids) == 0 {
		return CursorMergeCheckResult{}, nil
	}
	adapter, ok := s.providers.Get(accountdomain.ProviderConsole)
	if !ok {
		return CursorMergeCheckResult{}, fmt.Errorf("Console Provider 未注册")
	}
	reader, ok := adapter.(provider.CursorMergeStatusAdapter)
	if !ok {
		return CursorMergeCheckResult{}, fmt.Errorf("Cursor 合并状态检查未注册")
	}
	pool := s.syncPool
	if pool == nil {
		return CursorMergeCheckResult{}, fmt.Errorf("账号同步池未初始化")
	}
	if progress != nil {
		if err := progress(0, len(ids)); err != nil {
			return CursorMergeCheckResult{}, err
		}
	}

	var result CursorMergeCheckResult
	var resultMu sync.Mutex
	var observerMu sync.Mutex
	var progressMu sync.Mutex
	completed := 0
	var progressErr error
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	summary, batchErr := batch.ForEachObserved(runCtx, ids, batch.Options{Workers: pool.Limit(), Pool: pool}, func(workCtx context.Context, id uint64) (CursorMergeItemResult, error) {
		item := s.checkCursorMergeAccount(workCtx, id, reader)
		resultMu.Lock()
		switch item.Outcome {
		case CursorMergeOutcomeMerged:
			result.Merged++
			result.MergedIDs = append(result.MergedIDs, item.AccountID)
		case CursorMergeOutcomeUnmerged:
			result.Unmerged++
			result.UnmergedIDs = append(result.UnmergedIDs, item.AccountID)
		default:
			result.Failed++
		}
		resultMu.Unlock()
		if observer == nil {
			return item, cursorMergeItemError(item)
		}
		observerMu.Lock()
		observerErr := observer(item)
		observerMu.Unlock()
		if observerErr != nil {
			return item, observerErr
		}
		return item, cursorMergeItemError(item)
	}, func(_ int, _ batch.Result[CursorMergeItemResult]) {
		progressMu.Lock()
		defer progressMu.Unlock()
		completed++
		if progress != nil {
			if notifyErr := progress(completed, len(ids)); notifyErr != nil && progressErr == nil {
				progressErr = notifyErr
				cancel()
			}
		}
	})
	s.logBatchSummary("cursor_merge_check", pool, summary, batchErr)
	if batchErr != nil || progressErr != nil {
		return result, errors.Join(batchErr, progressErr)
	}
	return result, nil
}

func (s *Service) checkCursorMergeAccount(ctx context.Context, id uint64, reader provider.CursorMergeStatusAdapter) CursorMergeItemResult {
	item := CursorMergeItemResult{AccountID: id, Outcome: CursorMergeOutcomeFailed}
	value, err := s.accounts.Get(ctx, id)
	if err != nil {
		item.Reason = cursorMergeFailureReason(err)
		return item
	}
	item.Name = value.Name
	item.Email = value.Email
	if value.Provider != accountdomain.ProviderWeb {
		item.Reason = "仅 Grok Web 账号支持 Cursor 合并状态检查"
		return item
	}
	status, err := reader.ReadCursorMergeStatus(ctx, value)
	if err != nil {
		item.Reason = cursorMergeFailureReason(err)
		return item
	}
	if status.Merged {
		item.Outcome = CursorMergeOutcomeMerged
		item.Reason = "cursorMerged=true"
		return item
	}
	item.Outcome = CursorMergeOutcomeUnmerged
	if status.Known {
		item.Reason = "cursorMerged=false，尚未完成 Cursor 合并"
	} else {
		item.Reason = "上游未返回 cursorMerged，按未合并账号处理"
	}
	return item
}

func cursorMergeItemError(item CursorMergeItemResult) error {
	if item.Outcome != CursorMergeOutcomeFailed {
		return nil
	}
	if item.Reason == "" {
		return errors.New("Cursor 合并状态检查失败")
	}
	return errors.New(item.Reason)
}

func cursorMergeFailureReason(err error) string {
	switch {
	case errors.Is(err, provider.ErrUnauthorized):
		return "SSO 凭据未授权或已失效"
	case errors.Is(err, provider.ErrEgressBlocked):
		return "当前出口暂时无法访问上游"
	case errors.Is(err, context.DeadlineExceeded):
		return "检查上游合并状态超时"
	case errors.Is(err, context.Canceled):
		return "检查已取消"
	default:
		return "无法读取上游 Cursor 合并状态"
	}
}
