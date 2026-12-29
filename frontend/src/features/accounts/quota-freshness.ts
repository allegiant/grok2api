import type { AccountDTO } from "./accounts-api";

type WeeklyBilling = {
  usagePeriodType?: string;
  usagePeriodStart?: string;
  usagePeriodEnd?: string;
  creditUsagePercent: number;
  creditUsageReported?: boolean;
};

// Old snapshots collapsed missing values into zero. An ambiguous zero
// cannot confirm a plan or an unused weekly allowance.
export function hasReportedUsage(billing: WeeklyBilling) {
  return billing.creditUsageReported ?? billing.creditUsagePercent > 0;
}

export function weeklyBillingState(billing?: WeeklyBilling, now = Date.now()) {
  if (billing?.usagePeriodType !== "USAGE_PERIOD_TYPE_WEEKLY") return "none";
  const start = billing.usagePeriodStart ? Date.parse(billing.usagePeriodStart) : -Infinity;
  const end = Date.parse(billing.usagePeriodEnd ?? "");
  if (end <= now) return "expired";
  if (!hasReportedUsage(billing) || !(start <= now && now < end) || !Number.isFinite(billing.creditUsagePercent) || billing.creditUsagePercent < 0) return "missing";
  return "current";
}

export function currentWindows<T extends { resetAt?: string }>(windows: T[], now = Date.now()): T[] {
  return windows.filter((window) => !window.resetAt || Date.parse(window.resetAt) > now);
}

export const webProducts = [
  { mode: "fast", label: "chat" },
  { mode: "image_pro", label: "image" },
  { mode: "video_720p", label: "video" },
] as const;

// A successful request confirms access only at the time of use. Do not
// convert it to a balance or declare the product available after a timer.
export function webProductStatus(account: Pick<AccountDTO, "quotaWindows" | "webProducts">, mode: string, now = Date.now()) {
  const observed = account.webProducts?.find(o => o.mode === mode && Date.parse(o.observedAt) <= now);
  const window = currentWindows(account.quotaWindows ?? [], now).find(w => w.mode === mode && w.source === "upstream");
  const retryAt = Date.parse(observed?.retryAt ?? "");
  if (observed && retryAt > now && (!window || window.remaining > 0 || (window.resetAt && Date.parse(window.resetAt) < retryAt))) {
    return { kind: "limited", time: observed.retryAt, estimated: observed.estimated } as const;
  }
  if (window) return { kind: "counter", remaining: window.remaining, time: window.resetAt } as const;
  if (retryAt <= now) return { kind: "due" } as const;
  if (observed && !observed.retryAt && now - Date.parse(observed.observedAt) < 86_400_000) {
    return { kind: "success", time: observed.observedAt } as const;
  }
  return { kind: "unknown" } as const;
}

export function currentLinkedConsoleQuota(linked: AccountDTO["linkedConsoleQuota"], now = Date.now()) {
  if (!linked || !(Date.parse(linked.syncedAt) <= now && now < Date.parse(linked.resetAt))) return undefined;
  if (linked.budgetCents <= 0 || linked.remainingCents < 0 || linked.remainingCents > linked.budgetCents) return undefined;
  return linked;
}

// The shared Dashboard and provider balances are separate snapshots. Never
// use their difference to derive a remaining amount or a recovery decision.
export function quotaForDisplay(account: Pick<AccountDTO, "provider" | "dashboardQuota" | "billing" | "quotaWindows">, now = Date.now()) {
  const { provider, dashboardQuota, quotaWindows, billing } = account;
  const shared = dashboardQuota && Date.parse(dashboardQuota.resetAt) > now ? dashboardQuota : undefined;
  const sharedAt = Date.parse(shared?.syncedAt ?? "");
  if (provider === "grok_build" && billing && (!shared || Date.parse(billing.syncedAt) > sharedAt)) {
    return {
      planName: billing.planName?.trim() || shared?.planName,
      dashboard: weeklyBillingState(billing, now) === "current" ? undefined : shared,
    };
  }
  if (provider === "grok_console" && shared) {
    const native = currentWindows(quotaWindows ?? [], now).find((w) => w.mode === "console" && w.source === "upstream");
    if (native?.syncedAt && Date.parse(native.syncedAt) > sharedAt) {
      return { planName: shared.planName, dashboard: undefined };
    }
  }
  return { planName: shared?.planName, dashboard: shared };
}

export function requestProbeDue(reason: string, source: string, until?: string, now = Date.now()) {
  return reason === "waitingReset" && source === "upstreamExhaustion" && !!until && Date.parse(until) <= now;
}
