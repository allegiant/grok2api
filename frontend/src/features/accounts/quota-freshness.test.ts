import assert from "node:assert/strict";
import test from "node:test";
import { currentWindows, weeklyBillingState } from "./quota-freshness.ts";

const now = Date.parse("2026-12-28T12:00:00Z");
const week = {
  usagePeriodType: "USAGE_PERIOD_TYPE_WEEKLY",
  usagePeriodStart: "2026-12-24T02:10:02.681+00:00",
  usagePeriodEnd: "2026-12-31T02:10:02.681+00:00",
  creditUsagePercent: 23,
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
