import type { AccountProvider } from "./accounts-api";

// Web reports just the common reason in each group. Build and Console also
// report model-specific reasons, including ones absent from the latest counts.
const groups = [
  { key: "active", common: "active", modelOnly: [] },
  { key: "cooldown", common: "cooldown", modelOnly: ["continuationCooldown", "modelCooldown", "egressCooldown", "teamLimit"] },
  { key: "review", common: "probing", modelOnly: ["review"] },
  { key: "exhausted", common: "waitingReset", modelOnly: ["balance"] },
  { key: "error", common: "reauthRequired", modelOnly: ["risk"] },
  { key: "disabled", common: "disabled", modelOnly: ["unsupported", "outsidePool"] },
] as const;

export type AccountStatusGroup = typeof groups[number]["key"];

export function accountStatusGroup(reason: string): AccountStatusGroup {
  return groups.find(({ common, modelOnly }) => common === reason || modelOnly.some((key) => key === reason))?.key ?? "disabled";
}

export function accountStatusOptions(provider: AccountProvider, counts: Record<string, number> = {}) {
  return groups.map(({ key, common, modelOnly }) => {
    const reasons = provider === "grok_web" ? [common] : [common, ...modelOnly];
    const breakdown = reasons.filter((reason) => counts[reason] > 0).map((reason) => ({ reason, count: counts[reason] }));
    return {
      key,
      value: reasons.join(","),
      count: breakdown.reduce((sum, item) => sum + item.count, 0),
      breakdown,
    };
  });
}
