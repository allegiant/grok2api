import assert from "node:assert/strict";
import { describe, it } from "node:test";

import { settingsSchema, type SettingsForm } from "./settings-model.ts";

const inspection = settingsSchema.shape.poolInspection;
const defaults: NonNullable<SettingsForm["poolInspection"]> = {
  enabled: false,
  idleConcurrency: 5, lowConcurrency: 3, normalConcurrency: 1,
  lowLoad: 3, highLoad: 10, lowPercent: 10, targetPercent: 30,
  excellentHours: 48, healthyHours: 24, suspectHours: 2,
  dailyBudget: 1200, tickSeconds: 15,
};

describe("account pool inspection settings", () => {
  it("allows older servers to omit the entire section", () => {
    assert.equal(inspection.parse(undefined), undefined);
    assert.deepEqual(inspection.parse(defaults), defaults);
  });

  it("accepts equal concurrency and recheck intervals and inclusive limits", () => {
    assert.ok(inspection.safeParse({
      enabled: true,
      idleConcurrency: 32, lowConcurrency: 32, normalConcurrency: 32,
      lowLoad: 1, highLoad: 100000, lowPercent: 1, targetPercent: 100,
      excellentHours: 720, healthyHours: 720, suspectHours: 720,
      dailyBudget: 100000, tickSeconds: 5,
    }).success);
  });

  it("rejects invalid load, reserve, concurrency and interval ordering", () => {
    for (const change of [
      { lowLoad: 10 }, { lowPercent: 30 }, { idleConcurrency: 2 },
      { normalConcurrency: 4 }, { excellentHours: 23 }, { suspectHours: 25 },
    ]) {
      assert.equal(inspection.safeParse({ ...defaults, ...change }).success, false, JSON.stringify(change));
    }
  });

  it("requires positive integer values within server limits", () => {
    for (const change of [
      { dailyBudget: 0 }, { dailyBudget: 100001 }, { dailyBudget: 1.5 }, { tickSeconds: 4 },
      { tickSeconds: 3601 }, { idleConcurrency: 33 }, { highLoad: 100001 }, { lowPercent: 0 },
      { targetPercent: 101 }, { excellentHours: 721 }, { normalConcurrency: 0 },
    ]) {
      assert.equal(inspection.safeParse({ ...defaults, ...change }).success, false, JSON.stringify(change));
    }
  });
});
