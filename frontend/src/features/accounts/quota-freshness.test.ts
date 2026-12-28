import assert from "node:assert/strict";
import test from "node:test";
import { currentWindows, quotaForDisplay, requestProbeDue, weeklyBillingState } from "./quota-freshness.ts";

const now = Date.parse("2026-12-28T12:00:00Z");
const week = {
  usagePeriodType: "USAGE_PERIOD_TYPE_WEEKLY",
  usagePeriodStart: "2026-12-24T02:10:02.681+00:00",
  usagePeriodEnd: "2026-12-31T02:10:02.681+00:00",
  creditUsagePercent: 23,
  creditUsageReported: true,
};

test("weekly usage is independent of the plan, including zero and overage", () => {
  for (const creditUsagePercent of [0, 23, 26, 101]) {
    assert.equal(weeklyBillingState({ ...week, creditUsagePercent }, now), "current");
  }
  assert.equal(weeklyBillingState(undefined, now), "none");
  assert.equal(weeklyBillingState({ ...week, usagePeriodType: "monthly" }, now), "none");
});

test("an expired, future, or incomplete week is never current", () => {
  assert.equal(weeklyBillingState(week, Date.parse(week.usagePeriodEnd)), "expired");
  assert.equal(weeklyBillingState(week, Date.parse(week.usagePeriodStart) - 1), "missing");
  assert.equal(weeklyBillingState({ ...week, usagePeriodEnd: undefined }, now), "missing");
  assert.equal(weeklyBillingState({ ...week, creditUsagePercent: NaN }, now), "missing");
});

test("Web and Console keep fresh windows independently of expired ones", () => {
  const old = { mode: "fast", resetAt: week.usagePeriodStart };
  const current = { mode: "auto", resetAt: week.usagePeriodEnd };
  const noExpiry = { mode: "image_pro", resetAt: undefined };
  assert.deepEqual(currentWindows([old, current, noExpiry], now), [current, noExpiry]);
});

test("an absent usage field and a historical zero are different from explicit zero", () => {
  const zero = { ...week, creditUsagePercent: 0 };
  assert.equal(weeklyBillingState(zero, now), "current");
  assert.equal(weeklyBillingState({ ...zero, creditUsageReported: false }, now), "missing");
  assert.equal(weeklyBillingState({ ...zero, creditUsageReported: undefined }, now), "missing");
  assert.equal(weeklyBillingState({ ...week, creditUsageReported: undefined }, now), "current");
});

const dashboardQuota = { planName: "Free", usedCents: 11, budgetCents: 100, resetAt: week.usagePeriodEnd, syncedAt: "2026-12-28T10:10:00Z" };
const billing = {
  ...week, monthlyLimit: 0, used: 0, remaining: 0, onDemandCap: 0, onDemandUsed: 0, prepaidBalance: 0,
  isUnifiedBillingUser: true, syncedAt: "2026-12-28T11:00:00Z",
};

test("Build usage and plan each use the newest available report", () => {
  const account = { provider: "grok_build" as const, dashboardQuota, billing };
  assert.deepEqual(quotaForDisplay(account, now), { planName: "Free", dashboard: undefined });
  const partial = { ...billing, planName: "SuperGrok", creditUsageReported: false };
  assert.deepEqual(quotaForDisplay({ ...account, billing: partial }, now), { planName: "SuperGrok", dashboard: dashboardQuota });
  const old = { ...billing, syncedAt: week.usagePeriodStart };
  assert.equal(quotaForDisplay({ ...account, billing: old }, now).dashboard, dashboardQuota);
  const expired = { ...billing, usagePeriodEnd: week.usagePeriodStart };
  assert.equal(quotaForDisplay({ ...account, billing: expired }, now).dashboard, dashboardQuota);
  assert.equal(quotaForDisplay(account, Date.parse(week.usagePeriodEnd)).dashboard, undefined);
});

test("only a newer, live upstream Console window supersedes Dashboard usage", () => {
  const window = {
    mode: "console", remaining: 20, total: 100, usagePercent: 80, source: "upstream" as const,
    windowSeconds: 604800, resetAt: week.usagePeriodEnd, syncedAt: billing.syncedAt,
  };
  const account = { provider: "grok_console" as const, dashboardQuota, quotaWindows: [window] };
  assert.deepEqual(quotaForDisplay(account, now), { planName: "Free", dashboard: undefined });
  assert.equal(quotaForDisplay({ ...account, provider: "grok_web" }, now).dashboard, dashboardQuota);
  for (const change of [{ source: "estimated" as const }, { resetAt: week.usagePeriodStart }, { syncedAt: week.usagePeriodStart }]) {
    assert.equal(quotaForDisplay({ ...account, quotaWindows: [{ ...window, ...change }] }, now).dashboard, dashboardQuota);
  }
});

test("only an upstream restriction past the probe time awaits a real request", () => {
  assert.equal(requestProbeDue("waitingReset", "upstreamExhaustion", week.usagePeriodStart, now), true);
  assert.equal(requestProbeDue("waitingReset", "upstreamExhaustion", week.usagePeriodEnd, now), false);
  assert.equal(requestProbeDue("waitingReset", "upstreamBilling", week.usagePeriodStart, now), false);
  assert.equal(requestProbeDue("probing", "upstreamExhaustion", week.usagePeriodStart, now), false);
  assert.equal(requestProbeDue("waitingReset", "upstreamExhaustion", undefined, now), false);
});
