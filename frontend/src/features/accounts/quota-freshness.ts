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
