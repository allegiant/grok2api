type WeeklyBilling = {
  usagePeriodType?: string;
  usagePeriodStart?: string;
  usagePeriodEnd?: string;
  creditUsagePercent: number;
};

export function weeklyBillingState(billing?: WeeklyBilling, now = Date.now()) {
  if (billing?.usagePeriodType !== "USAGE_PERIOD_TYPE_WEEKLY") return "none";
  const start = billing.usagePeriodStart ? Date.parse(billing.usagePeriodStart) : -Infinity;
  const end = Date.parse(billing.usagePeriodEnd ?? "");
  if (end <= now) return "expired";
  if (!(start <= now && now < end) || !Number.isFinite(billing.creditUsagePercent) || billing.creditUsagePercent < 0) return "missing";
  return "current";
}

export function currentWindows<T extends { resetAt?: string }>(windows: T[], now = Date.now()): T[] {
  return windows.filter((window) => !window.resetAt || Date.parse(window.resetAt) > now);
}
