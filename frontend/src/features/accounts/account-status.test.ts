import assert from "node:assert/strict";
import test from "node:test";
import { accountStatusGroup, accountStatusOptions } from "./account-status.ts";

test("Build and Console use the same six groups for totals, rows and filters", () => {
  const counts = {
    active: 140, cooldown: 2, continuationCooldown: 1011, modelCooldown: 3, egressCooldown: 4, teamLimit: 5,
    review: 30, probing: 6, waitingReset: 2, balance: 4, risk: 7, reauthRequired: 8,
    disabled: 9, unsupported: 10, outsidePool: 11,
  };
  for (const provider of ["grok_build", "grok_console"] as const) {
    const options = accountStatusOptions(provider, counts);
    assert.deepEqual(options.map(({ key, count }) => [key, count]), [
      ["active", 140], ["cooldown", 1025], ["review", 36], ["exhausted", 6], ["error", 15], ["disabled", 30],
    ]);
    assert.deepEqual(options.flatMap(({ value }) => value.split(",")).sort(), Object.keys(counts).sort());
    for (const option of options) {
      for (const reason of option.value.split(",")) assert.equal(accountStatusGroup(reason), option.key);
    }
  }
});

test("zero counts stay out of the breakdown without changing the selected filter", () => {
  const before = accountStatusOptions("grok_build", { waitingReset: 2, balance: 0 });
  const after = accountStatusOptions("grok_build", { balance: 4 });
  const empty = accountStatusOptions("grok_build");
  for (const options of [before, after, empty]) {
    assert.equal(options.find(({ key }) => key === "exhausted")?.value, "waitingReset,balance");
  }
  assert.deepEqual(before.find(({ key }) => key === "exhausted")?.breakdown, [{ reason: "waitingReset", count: 2 }]);
});

test("Web uses one supported account-level filter per group", () => {
  const options = accountStatusOptions("grok_web");
  assert.deepEqual(options.map(({ value }) => value), ["active", "cooldown", "probing", "waitingReset", "reauthRequired", "disabled"]);
  for (const option of options) assert.equal(accountStatusGroup(option.value), option.key);
});
