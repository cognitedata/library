import {
  type LinkedShapeAttrs,
  linkedRefFromShapeAttrs,
} from "@/Blueprint/Blueprint/useRuleGroupEvaluation.lib";
import { buildListTruncationMeta } from "@/Blueprint/agent/listTruncation";
import {
  type ExceedancePoint,
  type ModeBExceedanceItem,
  countModeBItemsWithExceedances,
  formatModeBExceedanceItem,
} from "@/Blueprint/agent/timeseriesExceedanceOutput";
import { loadUnitCatalog } from "@/Blueprint/hooks/useQuery/useUnitCatalog";
import {
  type AppSettings,
  getAppSettingsFromNode,
  resolvedAppView,
} from "@/Blueprint/service/app-settings.service";
import type { BlueprintDefinition, PropertyBinding, RuleGroup } from "@/Blueprint/typings";
import { isAlertingFill } from "@/Blueprint/utils/fill-alert";
import { type RuleContext, buildRuleContext, ruleFires } from "@/Blueprint/utils/rule-context";
import { ornateExportShapeRuleKey } from "@/Blueprint/utils/rule-shape-keys";
import {
  buildRuleTargeting,
  ruleGroupsForShape,
  rulesForKind,
  shapeLinkFromAttrs,
} from "@/Blueprint/utils/rule-targeting";
import { getLimits } from "@/app-config";
import { type OrnateExport, flattenOrnateExport } from "@/ornate/ornate";
import type { ToolExecutionResult } from "@/services/atlas-agent/toolHandlers";
import { retrieveTimeSeries } from "@/utils/cdf/cdm-helpers";
import type { CogniteTimeSeriesInstance } from "@/utils/cdf/cdm-types";
import { getCdmSpace } from "@/utils/cdf/cdm-views";
import { type LinkedShapeRef, fetchBindingValues } from "@/utils/cdf/data-sources/binding-values";
import { buildDataSourceCatalog } from "@/utils/cdf/data-sources/catalog";
import { instanceKey } from "@/utils/cdf/data-sources/read-values";
import {
  type RuleValue,
  bindingValueKey,
  normalizedExtractor,
} from "@/utils/cdf/data-sources/resolve-binding";
import {
  type LatestReading,
  type TimeSeriesRef,
  readLatestDatapoints,
} from "@/utils/cdf/data-sources/time-series-latest";
import { runWithPool, withDmsLeafRetry } from "@/utils/cdf/dms-concurrency";
import { readingUnitLabel } from "@/utils/cdf/unit-label";
import type { CogniteClient, DatapointsMultiQuery } from "@cognite/sdk";

type FlatNode = { id?: string; attrs?: Record<string, unknown> };

/** One time series on the canvas, as the canvas reads it (same space fallback as rule evaluation). */
type CanvasSeries = {
  key: string;
  ref: LinkedShapeRef;
  node: FlatNode;
  name: string;
};

function text(value: unknown): string {
  return value == null ? "" : String(value).trim();
}

function canvasSeries(
  flat: FlatNode[],
  views: { assetSpace: string; timeSeriesSpace: string; fileSpace: string },
  nameFilter: string
): CanvasSeries[] {
  const out = new Map<string, CanvasSeries>();
  for (const node of flat) {
    const ref = linkedRefFromShapeAttrs(node.attrs as LinkedShapeAttrs | undefined, views);
    if (!ref || ref.resourceType !== "timeseries") continue;
    const name = text(node.attrs?.coreTimeseriesName) || ref.externalId;
    if (
      nameFilter &&
      !name.toLowerCase().includes(nameFilter) &&
      !ref.externalId.toLowerCase().includes(nameFilter)
    ) {
      continue;
    }
    const key = instanceKey(ref);
    if (!out.has(key)) out.set(key, { key, ref, node, name });
  }
  return [...out.values()];
}

/** The series' nodes (name, unit, classic id), read through the configured time series view. */
async function readSeriesNodes(
  sdk: CogniteClient,
  series: CanvasSeries[],
  timeSeriesView: ReturnType<typeof resolvedAppView>
): Promise<Map<string, CogniteTimeSeriesInstance>> {
  const bySpace = new Map<string, string[]>();
  for (const s of series) {
    const list = bySpace.get(s.ref.space) ?? [];
    list.push(s.ref.externalId);
    bySpace.set(s.ref.space, list);
  }
  const read = await runWithPool([...bySpace], 2, ([space, externalIds]) =>
    retrieveTimeSeries(sdk, externalIds, space, timeSeriesView).catch(
      () => [] as CogniteTimeSeriesInstance[]
    )
  );
  const out = new Map<string, CogniteTimeSeriesInstance>();
  for (const inst of read.flat()) {
    if (!inst.externalId) continue;
    out.set(
      instanceKey({ space: inst.space?.trim() || getCdmSpace(), externalId: inst.externalId }),
      inst
    );
  }
  return out;
}

function seriesRef(s: CanvasSeries, inst: CogniteTimeSeriesInstance | undefined): TimeSeriesRef {
  return {
    space: s.ref.space,
    externalId: s.ref.externalId,
    ...(typeof inst?.id === "number" ? { id: inst.id } : {}),
  };
}

const iso = (ms: number | undefined | null): string | null =>
  ms == null || !Number.isFinite(ms) ? null : new Date(ms).toISOString();

// ─── Exceedance (Mode B) ───────────────────────────────────────────────────────

type Point = { timestamp: number; value: string | number };

const EXCEEDANCES_CAP = 50;

function pointsOf(response: unknown): Point[] | undefined {
  const first = (response as Array<{ datapoints?: unknown[] }> | undefined)?.[0];
  if (!first) return undefined;
  const out: Point[] = [];
  for (const raw of first.datapoints ?? []) {
    const p = raw as { timestamp?: unknown; value?: unknown };
    if (typeof p.value !== "number" && typeof p.value !== "string") continue; // missing: skipped
    if (typeof p.value === "number" && !Number.isFinite(p.value)) continue;
    const ts =
      typeof p.timestamp === "number"
        ? p.timestamp
        : p.timestamp instanceof Date
          ? p.timestamp.getTime()
          : new Date(String(p.timestamp)).getTime();
    if (Number.isFinite(ts)) out.push({ timestamp: ts, value: p.value });
  }
  return out;
}

/**
 * The newest `maxPoints` raw datapoints of one series in `[startMs, endMs)`. The API returns points
 * oldest first, so the window is read backwards in time slices (each read forwards); a slice too
 * dense for one page is narrowed. The series is read by its node, or by its classic id when the
 * node is unknown to the datapoints API.
 */
export async function readNewestWindowDatapoints(
  sdk: CogniteClient,
  ref: TimeSeriesRef,
  startMs: number,
  endMs: number,
  maxPoints: number
): Promise<{ points: Point[]; coveredFrom: number }> {
  const items: DatapointsMultiQuery["items"][number][] = [
    { instanceId: { space: ref.space, externalId: ref.externalId } } as never,
  ];
  if (typeof ref.id === "number") items.push({ id: ref.id });
  let itemIndex = 0;

  const slices: Point[][] = [];
  let collected = 0;
  let sliceEnd = endMs;
  let sliceMs = Math.max(60_000, Math.ceil((endMs - startMs) / 8));
  for (let request = 0; request < getLimits().tsWindowMaxRequests; request++) {
    if (sliceEnd <= startMs || collected >= maxPoints) break;
    const sliceStart = Math.max(startMs, sliceEnd - sliceMs);
    const item = items[itemIndex];
    if (!item) break;
    const response = await withDmsLeafRetry("exceedance datapoints", () =>
      sdk.datapoints.retrieve({
        items: [item],
        start: sliceStart,
        end: sliceEnd,
        limit: getLimits().tsWindowPageSize,
        ignoreUnknownIds: true,
      } as DatapointsMultiQuery)
    );
    const points = pointsOf(response);
    if (points === undefined) {
      // Unknown under this id: try the classic id, same slice.
      itemIndex += 1;
      continue;
    }
    const rawCount = (response as Array<{ datapoints?: unknown[] }>)[0]?.datapoints?.length ?? 0;
    if (rawCount >= getLimits().tsWindowPageSize && sliceEnd - sliceStart > 1_000) {
      sliceMs = Math.max(1_000, Math.floor((sliceEnd - sliceStart) / 4));
      continue;
    }
    slices.unshift(points);
    collected += points.length;
    sliceEnd = sliceStart;
    if (points.length < maxPoints / 8) sliceMs *= 2;
  }
  const all = slices.flat();
  const points = all.length > maxPoints ? all.slice(all.length - maxPoints) : all;
  const coveredFrom =
    sliceEnd <= startMs && all.length <= maxPoints ? startMs : (points[0]?.timestamp ?? sliceEnd);
  return { points, coveredFrom };
}

/** Context values with one datapoint in place of the series' latest reading. */
function valuesAtPoint(
  base: Readonly<Record<string, RuleValue>> | undefined,
  ownDatapointBindings: ReadonlyArray<PropertyBinding>,
  point: Point
): Record<string, RuleValue> {
  const values: Record<string, RuleValue> = { ...base };
  for (const binding of ownDatapointBindings) {
    values[bindingValueKey(binding)] =
      normalizedExtractor(binding.extractor) === "TIMESTAMP" ? point.timestamp : point.value;
  }
  return values;
}

function scalarRuleNames(rule: { propertyBinding?: PropertyBinding[] }): string[] {
  return (rule.propertyBinding ?? []).map((b) => b.property);
}

/** First alerting rule that fires per group, for one datapoint. */
function exceedancesAt(
  groups: ReadonlyArray<{ group: RuleGroup; rules: RuleGroup["rules"] }>,
  values: Record<string, RuleValue>,
  point: Point
): ExceedancePoint[] {
  const out: ExceedancePoint[] = [];
  for (const { rules } of groups) {
    for (const rule of rules ?? []) {
      const names = scalarRuleNames(rule);
      const built = buildRuleContext(rule, values, names);
      if (built.missing.length > 0) continue;
      if (!ruleFires(rule, built.context as RuleContext, names)) continue;
      // Only red/orange fills are violations; a green fill is a satisfied minimum.
      if (isAlertingFill(rule.output?.fill)) {
        out.push({
          timestamp: new Date(point.timestamp).toISOString(),
          value: point.value,
          ruleName: rule.name ?? null,
          ruleExpression: rule.expression ?? "",
          metadata: (rule.metadata as Record<string, string>) ?? {},
        });
      }
      break; // first match wins within each group
    }
  }
  return out;
}

async function exceedanceResult(
  args: Record<string, unknown>,
  blueprint: BlueprintDefinition,
  sdk: CogniteClient,
  appSettings: AppSettings,
  series: CanvasSeries[],
  nodes: Map<string, CogniteTimeSeriesInstance>,
  latest: Map<string, LatestReading | null>
): Promise<ToolExecutionResult> {
  const lookbackHours = Math.max(1, Math.min(4380, Number(args.lookbackHours) || 168));
  const datapointLimit = Math.max(1, Math.min(1000, Number(args.datapointLimit) || 500));
  const groupNameFilter = text(args.ruleGroupName).toLowerCase();
  const endMs = Date.now() + 1; // the window's end is exclusive
  const startMs = endMs - 1 - lookbackHours * 3_600_000;

  const catalog = await buildDataSourceCatalog(sdk, {
    kind: "asset",
    configuredView: resolvedAppView(appSettings, "Asset"),
    ruleGroups: blueprint.ruleGroups,
  });
  const kinds = catalog.bindingViewKinds;
  const targeting = buildRuleTargeting(blueprint, kinds);
  const groupById = new Map((blueprint.ruleGroups ?? []).map((g) => [g.id, g]));

  // The groups each series' shape gets, decided as the canvas decides them.
  const groupsBySeries = new Map<string, Array<{ group: RuleGroup; rules: RuleGroup["rules"] }>>();
  const bindingsByShape = new Map<string, PropertyBinding[]>();
  const linkedRefs = new Map<string, LinkedShapeRef>();
  for (const s of series) {
    const attrs = s.node.attrs;
    const shapeKey = ornateExportShapeRuleKey(
      attrs as Parameters<typeof ornateExportShapeRuleKey>[0],
      s.node.id
    );
    const ids = ruleGroupsForShape(
      targeting,
      shapeLinkFromAttrs(attrs),
      blueprint.shapeRuleGroups?.[shapeKey] ?? []
    );
    const groups = ids
      .map((id) => groupById.get(id))
      .filter((g): g is RuleGroup => !!g)
      .filter((g) => !groupNameFilter || g.name.toLowerCase().includes(groupNameFilter))
      .map((group) => ({
        group,
        rules: rulesForKind(group, "timeseries", kinds).filter(
          (rule) => !(rule.propertyBinding ?? []).some((b) => b.relationType === "reverse_direct")
        ),
      }))
      .filter((g) => (g.rules ?? []).length > 0);
    groupsBySeries.set(s.key, groups);
    if (groups.length > 0) {
      bindingsByShape.set(
        s.key,
        groups.flatMap((g) => (g.rules ?? []).flatMap((r) => r.propertyBinding ?? []))
      );
      linkedRefs.set(s.key, s.ref);
    }
  }

  const fetched =
    linkedRefs.size > 0
      ? await fetchBindingValues(sdk, {
          bindingsByShape,
          linkedRefs,
          timeSeriesView: resolvedAppView(appSettings, "Time Series"),
          bindingViewKinds: kinds,
        })
      : undefined;

  const windowStart = new Date(startMs).toISOString();
  const windowEnd = new Date(endMs - 1).toISOString();
  const items = await runWithPool(series, 2, async (s): Promise<ModeBExceedanceItem> => {
    const groups = groupsBySeries.get(s.key) ?? [];
    const base = { externalId: s.ref.externalId, name: s.name, windowStart, windowEnd };
    if (groups.length === 0) {
      return {
        ...base,
        noRuleGroups: true,
        note: groupNameFilter
          ? `No rule group matching "${text(args.ruleGroupName)}" applies to this tag.`
          : "No rule groups apply to this time series tag.",
        totalDatapoints: 0,
        exceedanceCount: 0,
        exceedances: [],
      };
    }
    const { points, coveredFrom } = await readNewestWindowDatapoints(
      sdk,
      seriesRef(s, nodes.get(s.key)),
      startMs,
      endMs,
      datapointLimit
    );
    // The latest value is always checked, even when it arrived after the window was read.
    const reading = latest.get(s.key);
    if (
      reading &&
      reading.timestamp >= startMs &&
      !points.some((p) => p.timestamp === reading.timestamp)
    ) {
      points.push({ timestamp: reading.timestamp, value: reading.value });
    }

    const own = fetched?.ownDatapointBindingsByShape.get(s.key) ?? [];
    const baseValues = fetched?.valuesByShape[s.key];
    const exceedances: ExceedancePoint[] = [];
    for (const point of points) {
      exceedances.push(...exceedancesAt(groups, valuesAtPoint(baseValues, own, point), point));
    }
    return {
      ...base,
      ...(coveredFrom > startMs ? { windowStart: new Date(coveredFrom).toISOString() } : {}),
      ruleGroupName: groups.map((g) => g.group.name).join(", "),
      totalDatapoints: points.length,
      exceedanceCount: exceedances.length,
      ...(exceedances.length > EXCEEDANCES_CAP && { exceedancesTruncated: true }),
      exceedances,
    };
  });

  const summaryOnly = args.summaryOnly === true;
  const violationsOnly = args.violationsOnly === true;
  // The summary's first/last come from every exceedance; a full list keeps the newest ones.
  let formattedItems = items.map((item) => {
    const formatted = formatModeBExceedanceItem(item, summaryOnly);
    return formatted.exceedances && formatted.exceedances.length > EXCEEDANCES_CAP
      ? { ...formatted, exceedances: formatted.exceedances.slice(-EXCEEDANCES_CAP) }
      : formatted;
  });
  if (violationsOnly) {
    formattedItems = formattedItems.filter(
      (item) => !item.noRuleGroups && (item.exceedanceCount ?? 0) > 0
    );
  }
  const result = {
    type: "timeseries_values",
    mode: "exceedance",
    fetchedAt: new Date().toISOString(),
    lookbackHours,
    datapointLimit,
    ...(summaryOnly && { summaryOnly: true }),
    ...(violationsOnly && { violationsOnly: true }),
    totalItemsWithExceedances: countModeBItemsWithExceedances(formattedItems),
    items: formattedItems,
  };
  return { ok: true, text: JSON.stringify(result), data: [result] };
}

// ─── The tool ──────────────────────────────────────────────────────────────────

/**
 * `get_timeseries_values`: the latest value (and optionally the one before it, with the delta) of
 * every time series on the canvas, read exactly as the chips and rules read them: same space, same
 * reader, keyed by space and externalId, units through the shared unit rules. With `lookbackHours`
 * it checks the newest raw datapoints in that window against the rule groups that apply to each
 * series (rule targeting), with the same rule context as the canvas.
 */
export async function handleGetBlueprintTimeseriesValues(
  args: Record<string, unknown>,
  blueprint: BlueprintDefinition | undefined,
  sdk: CogniteClient,
  appDmConfig: AppSettings,
  liveOrnate?: OrnateExport
): Promise<ToolExecutionResult> {
  if (!blueprint) return { ok: false, text: "No blueprint loaded." };
  const appSettings = appDmConfig ?? getAppSettingsFromNode();

  const nameFilter = text(args.nameFilter).toLowerCase();
  const limit = Math.max(1, Math.min(200, Number(args.limit) || 100));
  const includePrevious = Boolean(args.includePrevious);

  const shapesSource = liveOrnate ?? blueprint.ornateShapes;
  const flat = flattenOrnateExport(shapesSource ?? ({} as OrnateExport)) as FlatNode[];
  if (flat.length > 0 && !flat.some((n) => n.attrs?.coreTimeseriesExternalId)) {
    return {
      ok: false,
      text: "Blueprint is still initializing — call this tool again in a moment.",
    };
  }

  const timeSeriesView = resolvedAppView(appSettings, "Time Series");
  const all = canvasSeries(
    flat,
    {
      assetSpace: resolvedAppView(appSettings, "Asset").space,
      timeSeriesSpace: timeSeriesView.space,
      fileSpace: resolvedAppView(appSettings, "File").space,
    },
    nameFilter
  );
  const series = all.slice(0, limit);
  const listMeta = buildListTruncationMeta(all.length, series.length, limit);
  if (series.length === 0) {
    const empty = {
      type: "timeseries_values" as const,
      fetchedAt: new Date().toISOString(),
      ...listMeta,
      items: [],
    };
    return { ok: true, text: JSON.stringify(empty), data: [empty] };
  }

  try {
    const [nodes, units] = await Promise.all([
      readSeriesNodes(sdk, series, timeSeriesView),
      loadUnitCatalog(sdk),
    ]);
    const latest = await readLatestDatapoints(
      sdk,
      series.map((s) => seriesRef(s, nodes.get(s.key)))
    );

    if (args.lookbackHours !== undefined) {
      return await exceedanceResult(
        args,
        { ...blueprint, ornateShapes: shapesSource as never },
        sdk,
        appSettings,
        series,
        nodes,
        latest
      );
    }

    const previous = includePrevious
      ? await readLatestDatapoints(
          sdk,
          series.flatMap((s) => {
            const current = latest.get(s.key);
            return current
              ? [{ ...seriesRef(s, nodes.get(s.key)), before: current.timestamp }]
              : [];
          })
        )
      : new Map<string, LatestReading | null>();

    const items = series.map((s) => {
      const inst = nodes.get(s.key);
      const current = latest.get(s.key) ?? null;
      const prev = previous.get(s.key) ?? null;
      const unit = readingUnitLabel(current, inst, units, s.node.attrs?.coreTimeseriesUnit);
      const delta =
        typeof current?.value === "number" && typeof prev?.value === "number"
          ? current.value - prev.value
          : null;
      return {
        externalId: s.ref.externalId,
        space: s.ref.space,
        name: s.name,
        unit: unit ?? null,
        // ISO strings so the timestamp is shown without a timezone guess.
        current: { value: current?.value ?? null, timestamp: iso(current?.timestamp) },
        ...(includePrevious && {
          previous: { value: prev?.value ?? null, timestamp: iso(prev?.timestamp) },
        }),
        ...(includePrevious && delta !== null && { delta }),
      };
    });

    const result = {
      type: "timeseries_values",
      fetchedAt: new Date().toISOString(),
      ...listMeta,
      items,
    };
    return { ok: true, text: JSON.stringify(result), data: [result] };
  } catch (err) {
    console.error("[get_timeseries_values] error:", err);
    return {
      ok: false,
      text: `Failed to fetch timeseries values: ${err instanceof Error ? err.message : String(err)}`,
    };
  }
}
