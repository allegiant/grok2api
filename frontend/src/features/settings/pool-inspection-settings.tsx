import { useQuery } from "@tanstack/react-query";
import { RefreshCw } from "lucide-react";
import { Controller, type UseFormReturn } from "react-hook-form";
import { useTranslation } from "react-i18next";

import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Spinner } from "@/components/ui/spinner";
import { Switch } from "@/components/ui/switch";
import { getPoolInspectionStatus, type SettingsSnapshotDTO } from "@/features/settings/settings-api";
import { SettingsField, SettingsSection } from "@/features/settings/settings-fields";
import type { SettingsForm } from "@/features/settings/settings-model";
import { formatDateTime } from "@/shared/lib/format";

const groups = [
  { title: "limits", fields: [["dailyBudget", 1, 100000], ["tickSeconds", 5, 3600]] },
  { title: "load", fields: [
    ["lowLoad", 1, 100000], ["highLoad", 1, 100000],
    ["idleConcurrency", 1, 32], ["lowConcurrency", 1, 32], ["normalConcurrency", 1, 32],
  ] },
  { title: "reserve", fields: [["lowPercent", 1, 100], ["targetPercent", 1, 100]] },
  { title: "interval", fields: [["excellentHours", 1, 720], ["healthyHours", 1, 720], ["suspectHours", 1, 720]] },
] as const;

type InspectionProps = {
  form: UseFormReturn<SettingsForm>;
  mode: SettingsSnapshotDTO["continuationCheck"];
  revision: string;
};

export function PoolInspectionSettings({ form, mode, revision }: InspectionProps) {
  const { t } = useTranslation();
  const canEnable = mode === "verify" || mode === "cooldown";
  return (
    <>
      <SettingsSection title={t("settingsInspection.title")}>
        <SettingsField controlId="inspection-enabled" label={t("settingsInspection.enabled")}
          description={t("settingsInspection.enabledHelp")} badge={mode ?? "off"}>
          <Controller control={form.control} name="poolInspection.enabled" render={({ field }) => (
            <div className="flex h-9 items-center">
              <Switch id="inspection-enabled" checked={Boolean(field.value)} onCheckedChange={field.onChange}
                disabled={!canEnable && !field.value} />
            </div>
          )} />
        </SettingsField>
        {!canEnable && <p className="pb-4 text-xs text-destructive">{t("settingsInspection.requireMode")}</p>}
        <InspectionStatus revision={revision} />
      </SettingsSection>
      {groups.map(({ title, fields }) => (
        <SettingsSection key={title} title={t(`settingsInspection.${title}`)}>
          {fields.map(([key, min, max]) => (
            <SettingsField key={key} controlId={`inspection-${key}`} label={t(`settingsInspection.${key}`)}
              description={t(`settingsInspection.${key}Help`)} error={form.formState.errors.poolInspection?.[key]?.message}>
              <Input id={`inspection-${key}`} type="number" min={min} max={max} step={1}
                aria-invalid={!!form.formState.errors.poolInspection?.[key]}
                {...form.register(`poolInspection.${key}`, { valueAsNumber: true })} />
            </SettingsField>
          ))}
        </SettingsSection>
      ))}
    </>
  );
}

function InspectionStatus({ revision }: { revision: string }) {
  const { t, i18n } = useTranslation();
  const query = useQuery({
    queryKey: ["settings", "pool-inspection", revision],
    queryFn: getPoolInspectionStatus,
    refetchInterval: 30_000,
  });
  const status = query.data;
  const showCounts = status?.enabled && status.updatedAt && !["disabled", "starting", "error"].includes(status.reason);
  const showRecovery = status?.mode === "cooldown" && (status.recoveryDue !== undefined || status.recoveryRunning !== undefined);
  return (
    <div className="space-y-3 rounded-lg border p-4 text-xs" aria-live="polite">
      <div className="flex flex-wrap items-center gap-2">
        <h3 className="font-medium">{t("settingsInspection.status")}</h3>
        {status && <Badge variant="secondary">{t(`settingsInspection.reasons.${status.reason}`)}</Badge>}
        <Button type="button" size="sm" variant="ghost" className="ml-auto" disabled={query.isFetching}
          onClick={() => void query.refetch()}>
          {query.isFetching ? <Spinner /> : <RefreshCw />}{t("common.refresh")}
        </Button>
      </div>
      {query.isError && <p className="text-destructive">{t("settingsInspection.fetchFailed")}</p>}
      {status && (
        <>
          {showCounts && status.testAvailable !== undefined && status.testUnavailable !== undefined && (
            <div className="space-y-2 border-b pb-3">
              <h4 className="font-medium">{t("settingsInspection.testResults")}</h4>
              <dl className="grid grid-cols-2 gap-3">
                <div className="rounded-md bg-emerald-500/10 px-3 py-2 text-emerald-700 dark:text-emerald-300">
                  <dt>{t("settingsInspection.testAvailable")}</dt>
                  <dd className="mt-1 text-lg font-medium tabular-nums">{status.testAvailable.toLocaleString(i18n.language)}</dd>
                </div>
                <div className="rounded-md bg-amber-500/10 px-3 py-2 text-amber-700 dark:text-amber-300">
                  <dt>{t("settingsInspection.testUnavailable")}</dt>
                  <dd className="mt-1 text-lg font-medium tabular-nums">{status.testUnavailable.toLocaleString(i18n.language)}</dd>
                </div>
              </dl>
              <p className="leading-5 text-muted-foreground">{t("settingsInspection.testHelp")}</p>
              {status.codingPassed !== undefined && status.codingFailed !== undefined && (
                <div className="space-y-2 border-t pt-3">
                  <h4 className="font-medium">{t("settingsInspection.codingTitle")}</h4>
                  <dl className="grid grid-cols-2 gap-3">
                    <Metric label={t("settingsInspection.codingPassed")} value={status.codingPassed.toLocaleString(i18n.language)} />
                    <Metric label={t("settingsInspection.codingFailed")} value={status.codingFailed.toLocaleString(i18n.language)} />
                  </dl>
                  <p className="leading-5 text-muted-foreground">{t("settingsInspection.codingHelp")}</p>
                </div>
              )}
              {status.mode === "verify" && <p className="text-muted-foreground">{t("settingsInspection.verifyHelp")}</p>}
            </div>
          )}
          {status.enabled && (
            <dl className="grid grid-cols-2 gap-4 sm:grid-cols-3">
              {showCounts && (
                <>
                  <Metric label={t("settingsInspection.eligible")} value={status.eligible} />
                  <Metric label={t("settingsInspection.healthy")} value={`${status.healthy} / ${status.target}`} />
                  <Metric label={t("settingsInspection.due")} value={status.due} />
                </>
              )}
              <Metric label={t("settingsInspection.requests")} value={status.load} />
              <Metric label={t("settingsInspection.running")} value={`${status.running} / ${status.concurrency}`} />
              <Metric label={t("settingsInspection.used")} value={`${status.used} / ${status.budget}`} />
            </dl>
          )}
          {showRecovery && (
            <div className="space-y-2 border-t pt-3">
              <dl className="grid grid-cols-2 gap-4 sm:grid-cols-3">
                {status.recoveryDue !== undefined && <Metric label={t("settingsInspection.recoveryDue")} value={status.recoveryDue} />}
                {status.recoveryRunning !== undefined && <Metric label={t("settingsInspection.recoveryRunning")} value={status.recoveryRunning} />}
              </dl>
              <p className="leading-5 text-muted-foreground">{t("settingsInspection.recoveryHelp")}</p>
            </div>
          )}
          {status.reason === "paused" && status.pausedUntil && (
            <p>{t("settingsInspection.pausedUntil", { time: formatDateTime(status.pausedUntil, i18n.language) })}</p>
          )}
          {status.updatedAt && <p className="text-muted-foreground">
            {t("settingsInspection.updated", { time: formatDateTime(status.updatedAt, i18n.language) })}
          </p>}
        </>
      )}
    </div>
  );
}

function Metric({ label, value }: { label: string; value: string | number }) {
  return <div><dt className="text-muted-foreground">{label}</dt><dd className="mt-1 text-sm font-medium tabular-nums">{value}</dd></div>;
}
