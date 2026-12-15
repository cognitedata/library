import type { PropertyBinding } from "@/Blueprint/typings";
import { cdmTimeSeriesToLegacy, retrieveTimeSeries } from "@/utils/cdf/cdm-helpers";
import type { CogniteTimeSeriesInstance } from "@/utils/cdf/cdm-types";
import { getCdmSpace, getCogniteDescribableView } from "@/utils/cdf/cdm-views";
import { runWithPool } from "@/utils/cdf/dms-concurrency";
import type { ViewReference } from "@/utils/cdf/index";
import type { CogniteClient, Datapoints, Timeseries } from "@cognite/sdk";

import { isBindingForResource, loadBindingViewIndex } from "./catalog";
import { instanceSpaceKey, resolveInstanceSpacesForView } from "./instance-space";
import {
  type InstanceRef,
  type ReadFailures,
  type ViewValues,
  instanceKey,
  readViewValuesBulk,
} from "./read-values";
import {
  type RawBindingValue,
  type ReferencedNodeData,
  type RuleValue,
  bindingValueKey,
  bindingViewCandidates,
  isDatapointExtractor,
  normalizedExtractor,
  resolveBindingView,
  resolveRawBindingValue,
  resolveReferencedValue,
  toRuleValue,
} from "./resolve-binding";
import {
  type LatestFailures,
  type LatestReading,
  type TimeSeriesRef,
  readLatestDatapoints,
} from "./time-series-latest";
import type { ResourceKind } from "./view-kind";
import { bindingViewRef, viewKey } from "./view-ref";

/** The node a shape links to (space already resolved). */
export type LinkedShapeRef = { space: string; externalId: string; resourceType: ResourceKind };

/** Values per shape, each under its binding's view-qualified key (`bindingValueKey`). */
export type BindingValuesByShape = Record<string, Record<string, RuleValue>>;

export type BindingValuesResult = {
  valuesByShape: BindingValuesByShape;
  /** Linked and referenced time series that were read (legacy shape). */
  timeseries: Timeseries[];
  /** Their latest datapoints (one per series; `instanceId` names the series). */
  datapoints: Datapoints[];
  /** The latest reading of every time series read, keyed by `instanceKey`. */
  latestByInstance: ReadonlyMap<string, LatestReading | null>;
  /**
   * Per time series shape, the bindings that read its own latest datapoint (`latest_value`,
   * CURRENT_VALUE, TIMESTAMP). A history check swaps each past datapoint in for these.
   */
  ownDatapointBindingsByShape: ReadonlyMap<string, ReadonlyArray<PropertyBinding>>;
  /**
   * Per shape, the values that came from a time series' latest datapoint: under which key, from
   * which series (`instanceKey`), and whether it is the value or its timestamp. A refreshed reading
   * can be patched in without reading anything else again.
   */
  datapointSourcesByShape: DatapointSourcesByShape;
  /**
   * False when a read failed (not a confirmed "no value"): `valuesByShape` then holds what could be
   * read and `incompleteByShape` names the values that could not. Callers must not treat those as
   * fetched, and should read again later.
   */
  complete: boolean;
  /** Per shape, the `bindingValueKey`s whose value could not be read. Empty when `complete`. */
  incompleteByShape: Record<string, string[]>;
};

export type DatapointSource = { key: string; series: InstanceRef; part: "value" | "timestamp" };
export type DatapointSourcesByShape = Record<string, DatapointSource[]>;

/**
 * Reads `view` for `instances`. Nodes the view has no data for in their given space are looked up
 * again in the space the view does hold them in (a node can sit in another space per view); the
 * values come back under the original `instanceKey`.
 */
async function readViewForInstances(
  client: CogniteClient,
  view: ViewReference,
  instances: ReadonlyArray<InstanceRef>,
  canMove: (ref: InstanceRef) => boolean,
  failures?: ReadFailures
): Promise<Map<string, ViewValues>> {
  const key = viewKey(view);
  const first =
    (await readViewValuesBulk(client, [view], instances, failures)).get(key) ?? new Map();
  // A failed read says nothing about where the node is: do not go looking in other spaces.
  if (failures?.failedViews.has(key)) return first;
  const missing = instances.filter((ref) => canMove(ref) && !first.has(instanceKey(ref)));
  if (missing.length === 0) return first;
  const spaces = await resolveInstanceSpacesForView(
    client,
    missing.map((ref) => ({ externalId: ref.externalId, storedSpace: ref.space })),
    view
  );
  const moved = missing
    .map((ref) => ({
      from: ref,
      to: {
        space: spaces.get(instanceSpaceKey(ref.externalId, ref.space)) ?? "",
        externalId: ref.externalId,
      },
    }))
    .filter(({ from, to }) => to.space && to.space !== from.space);
  if (moved.length === 0) return first;
  const again = (
    await readViewValuesBulk(
      client,
      [view],
      moved.map((m) => m.to),
      failures
    )
  ).get(key);
  for (const { from, to } of moved) {
    const values = again?.get(instanceKey(to));
    if (values) first.set(instanceKey(from), values);
  }
  return first;
}

/**
 * Reads every scalar binding's value for every shape: each binding from its own view, through the
 * shared reader, resolved by the shared rules. Canvas rule evaluation and the agent's rule tools both
 * call this, so they always see the same values.
 *
 * - Relation (`reverse_direct`) bindings are skipped: the relation pass reads them.
 * - A binding only applies to shapes linked to its view's kind of resource (`bindingViewKinds`).
 * - A rule's property name is matched against its view's defined properties; when the view doesn't
 *   define it, against the views that implement it (the first with a value, in sorted order). A view
 *   that doesn't implement the bound view is never read for it.
 * - Each view is read in the space it holds the node in (it can differ per view).
 * - A time series shape reads its own latest datapoint for `latest_value` / CURRENT_VALUE / TIMESTAMP.
 * - A direct relation reads the referenced node's latest datapoint, name or metadata, per extractor.
 * - Values are stored only under the view-qualified key, never under the plain property name.
 */
export async function fetchBindingValues(
  client: CogniteClient,
  input: {
    bindingsByShape: ReadonlyMap<string, ReadonlyArray<PropertyBinding>>;
    linkedRefs: ReadonlyMap<string, LinkedShapeRef>;
    timeSeriesView: ViewReference;
    bindingViewKinds: ReadonlyMap<string, ResourceKind | undefined> | undefined;
    /** How latest datapoints are read (the page reads through its shared cache). */
    readLatest?: (
      refs: ReadonlyArray<TimeSeriesRef>,
      /** Fill with the series whose read failed (they are not "no value"). */
      failures: LatestFailures
    ) => Promise<ReadonlyMap<string, LatestReading | null>>;
  }
): Promise<BindingValuesResult> {
  const { bindingsByShape, linkedRefs, timeSeriesView, bindingViewKinds } = input;
  const readLatest =
    input.readLatest ?? ((refs, failures) => readLatestDatapoints(client, refs, failures));

  const requests: Array<{
    shapeKey: string;
    linkedRef: LinkedShapeRef;
    viewKey?: string;
    /** Views to read for this binding: the bound view, or the views implementing it. */
    readViews: ViewReference[];
    binding: PropertyBinding;
  }> = [];
  const assetInstanceKeys = new Set<string>();
  for (const [shapeKey, bindings] of bindingsByShape) {
    const linkedRef = linkedRefs.get(shapeKey);
    if (!linkedRef) continue;
    for (const binding of bindings) {
      if (binding.relationType === "reverse_direct") continue;
      if (!isBindingForResource(binding, linkedRef.resourceType, bindingViewKinds)) continue;
      const ref = bindingViewRef(binding);
      requests.push({
        shapeKey,
        linkedRef,
        viewKey: ref ? viewKey(ref) : undefined,
        readViews: ref ? [ref] : [],
        binding,
      });
    }
  }

  // Definitions of the bound views and (only when a property isn't in its own view) their implementers.
  const index = await loadBindingViewIndex(
    client,
    requests.map((request) => request.binding)
  );
  const definedByView = new Map<string, string[]>(
    [...index.definitions].map(([key, def]) => [key, def.properties.map((p) => p.identifier)])
  );
  const viewRefsByKey = new Map<string, ViewReference>();
  const instancesByViewKey = new Map<string, Map<string, InstanceRef>>();
  for (const request of requests) {
    const resolved = bindingViewCandidates(request.binding, index);
    if (resolved.known && resolved.candidates.length > 0) {
      request.readViews = resolved.candidates.map((c) => c.view);
    }
    const instance = {
      space: request.linkedRef.space,
      externalId: request.linkedRef.externalId,
    };
    if (request.linkedRef.resourceType === "asset") assetInstanceKeys.add(instanceKey(instance));
    for (const view of request.readViews) {
      const key = viewKey(view);
      viewRefsByKey.set(key, view);
      const instances = instancesByViewKey.get(key) ?? new Map<string, InstanceRef>();
      instances.set(instanceKey(instance), instance);
      instancesByViewKey.set(key, instances);
    }
  }

  const valuesByView = new Map<string, Map<string, ViewValues>>();
  const failures: ReadFailures = { failedViews: new Set() };
  await Promise.all(
    [...instancesByViewKey].map(async ([key, instances]) => {
      const ref = viewRefsByKey.get(key);
      if (!ref) return;
      valuesByView.set(
        key,
        await readViewForInstances(
          client,
          ref,
          [...instances.values()],
          (inst) => assetInstanceKeys.has(instanceKey(inst)),
          failures
        )
      );
    })
  );

  const resolutions: Array<{
    request: (typeof requests)[number];
    shapeKey: string;
    binding: PropertyBinding;
    raw: RawBindingValue;
    target?: InstanceRef;
  }> = [];
  const targets = new Map<string, InstanceRef>();
  const linkedTimeseriesTargets = new Set<string>();
  const ownDatapointBindingsByShape = new Map<string, PropertyBinding[]>();
  const incompleteByShape: Record<string, string[]> = {};
  const markIncomplete = (request: (typeof requests)[number]) => {
    const keys = incompleteByShape[request.shapeKey] ?? [];
    incompleteByShape[request.shapeKey] = keys;
    const qualified = bindingValueKey(request.binding);
    if (!keys.includes(qualified)) keys.push(qualified);
  };
  // A value that is absent could not be read when the index is partial or one of its views failed.
  const readFailedFor = (request: (typeof requests)[number]) =>
    index.complete === false || request.readViews.some((v) => failures.failedViews.has(viewKey(v)));
  for (const request of requests) {
    const nodeKey = instanceKey(request.linkedRef);
    const valuesIn = (view: ViewReference) => valuesByView.get(viewKey(view))?.get(nodeKey);
    // The view the value comes from: the bound view, or the implementing view that has it.
    const chosen = resolveBindingView(
      request.binding,
      index,
      (view, property) => valuesIn(view)?.[property] != null
    );
    const readKey = chosen ? viewKey(chosen.view) : request.viewKey;
    const values = chosen
      ? valuesIn(chosen.view)
      : readKey
        ? valuesByView.get(readKey)?.get(nodeKey)
        : undefined;
    const raw = resolveRawBindingValue(
      values,
      request.binding,
      request.linkedRef.resourceType,
      request.viewKey ? bindingViewKinds?.get(request.viewKey) : undefined,
      readKey ? definedByView.get(readKey) : undefined
    );
    if (raw.kind === "missing") {
      if (readFailedFor(request)) markIncomplete(request);
      continue;
    }
    let target: InstanceRef | undefined;
    if (raw.kind === "linkedDatapoint") {
      target = { space: request.linkedRef.space, externalId: request.linkedRef.externalId };
      linkedTimeseriesTargets.add(instanceKey(target));
      const own = ownDatapointBindingsByShape.get(request.shapeKey) ?? [];
      own.push(request.binding);
      ownDatapointBindingsByShape.set(request.shapeKey, own);
    } else if (raw.kind === "reference") {
      target = { space: raw.ref.space ?? request.linkedRef.space, externalId: raw.ref.externalId };
    }
    if (target) targets.set(instanceKey(target), target);
    resolutions.push({
      request,
      shapeKey: request.shapeKey,
      binding: request.binding,
      raw,
      target,
    });
  }

  // Linked and referenced nodes read as time series: instances (name, metadata), latest datapoints.
  const bySpace = new Map<string, string[]>();
  for (const target of targets.values()) {
    const list = bySpace.get(target.space) ?? [];
    if (!list.includes(target.externalId)) list.push(target.externalId);
    bySpace.set(target.space, list);
  }
  // Referenced series whose node lookup failed: their name, metadata and id are unknown, not absent.
  const failedLookupKeys = new Set<string>();
  const tsInstances: CogniteTimeSeriesInstance[] =
    bySpace.size > 0
      ? (
          await runWithPool([...bySpace.entries()], 3, ([space, externalIds]) =>
            retrieveTimeSeries(client, externalIds, space, timeSeriesView, () => {
              for (const externalId of externalIds) {
                failedLookupKeys.add(instanceKey({ space, externalId }));
              }
            })
          )
        ).flat()
      : [];
  const tsByKey = new Map<string, CogniteTimeSeriesInstance>();
  for (const inst of tsInstances) {
    if (!inst.externalId) continue;
    tsByKey.set(
      instanceKey({ space: inst.space?.trim() || getCdmSpace(), externalId: inst.externalId }),
      inst
    );
  }

  // Latest datapoints only for time series: an asset never has any.
  const forLatest: TimeSeriesRef[] = [];
  for (const [key, target] of targets) {
    const inst = tsByKey.get(key);
    if (inst) forLatest.push({ ...target, id: typeof inst.id === "number" ? inst.id : undefined });
    else if (linkedTimeseriesTargets.has(key)) forLatest.push(target);
  }
  const latestKeys = new Set(forLatest.map(instanceKey));
  const latestFailures: LatestFailures = { failedKeys: new Set() };
  const latestByInstance: ReadonlyMap<string, LatestReading | null> =
    forLatest.length > 0
      ? await readLatest(forLatest, latestFailures)
      : new Map<string, LatestReading | null>();

  // Names of referenced nodes that aren't time series (NAME on a direct relation to an asset).
  const nameTargets = [...targets].filter(([key]) => !tsByKey.has(key)).map(([, target]) => target);
  const needsNames = resolutions.some(
    (r) => r.raw.kind === "reference" && normalizedExtractor(r.binding.extractor) === "NAME"
  );
  const nameFailures: ReadFailures = { failedViews: new Set() };
  const names =
    nameTargets.length > 0 && needsNames
      ? (
          await readViewValuesBulk(client, [getCogniteDescribableView()], nameTargets, nameFailures)
        ).get(viewKey(getCogniteDescribableView()))
      : undefined;

  const dataFor = (target: InstanceRef | undefined): ReferencedNodeData | undefined => {
    if (!target) return undefined;
    const key = instanceKey(target);
    const legacy = tsByKey.has(key) ? cdmTimeSeriesToLegacy(tsByKey.get(key)!) : undefined;
    const latest = latestByInstance.get(key);
    const described = names?.get(key)?.name;
    return {
      latest: latest ? { value: latest.value, timestamp: latest.timestamp } : undefined,
      name: legacy?.name ?? (typeof described === "string" ? described : undefined),
      metadata: legacy?.metadata as Record<string, unknown> | undefined,
    };
  };

  const valuesByShape: BindingValuesByShape = {};
  const datapointSourcesByShape: DatapointSourcesByShape = {};
  for (const resolution of resolutions) {
    const { raw, binding, target, shapeKey } = resolution;
    const isTimestamp = normalizedExtractor(binding.extractor) === "TIMESTAMP";
    // A shape's own series: its latest value (or timestamp), whatever extractor `latest_value`
    // was saved with. A reference reads per its extractor.
    const readsDatapoint =
      raw.kind === "linkedDatapoint" ||
      (raw.kind === "reference" && isDatapointExtractor(binding.extractor));
    if (readsDatapoint && target && latestKeys.has(instanceKey(target))) {
      const sources = datapointSourcesByShape[shapeKey] ?? [];
      sources.push({
        key: bindingValueKey(binding),
        series: target,
        part: isTimestamp ? "timestamp" : "value",
      });
      datapointSourcesByShape[shapeKey] = sources;
    }
    // A failed read of the series (or of its node, or of a referenced node's name) is not "no value".
    const targetKey = target ? instanceKey(target) : "";
    const referencedReadFailed =
      raw.kind !== "value" &&
      ((readsDatapoint && latestFailures.failedKeys.has(targetKey)) ||
        failedLookupKeys.has(targetKey) ||
        (raw.kind === "reference" &&
          normalizedExtractor(binding.extractor) === "NAME" &&
          !tsByKey.has(targetKey) &&
          nameFailures.failedViews.size > 0));
    if (referencedReadFailed) markIncomplete(resolution.request);
    const value =
      raw.kind === "value"
        ? raw.value
        : raw.kind === "linkedDatapoint"
          ? datapointValue(latestByInstance.get(target ? instanceKey(target) : ""), isTimestamp)
          : resolveReferencedValue(binding, dataFor(target));
    if (value === undefined) {
      if (readFailedFor(resolution.request)) markIncomplete(resolution.request);
      continue;
    }
    const values = valuesByShape[resolution.shapeKey] ?? {};
    const qualified = bindingValueKey(resolution.binding);
    if (!(qualified in values)) values[qualified] = value;
    valuesByShape[resolution.shapeKey] = values;
  }

  const timeseries = new Map<string, Timeseries>();
  for (const [key, inst] of tsByKey) timeseries.set(key, cdmTimeSeriesToLegacy(inst));
  const datapoints: Datapoints[] = [];
  for (const [key, reading] of latestByInstance) {
    if (!reading) continue;
    const target = targets.get(key);
    if (!target) continue;
    const base = {
      id: 0,
      externalId: target.externalId,
      instanceId: { space: target.space, externalId: target.externalId },
    };
    datapoints.push(
      reading.isString
        ? ({
            ...base,
            isString: true,
            datapoints: [{ timestamp: new Date(reading.timestamp), value: String(reading.value) }],
          } as Datapoints)
        : ({
            ...base,
            isString: false,
            isStep: false,
            datapoints: [{ timestamp: new Date(reading.timestamp), value: Number(reading.value) }],
          } as Datapoints)
    );
  }
  return {
    valuesByShape,
    timeseries: [...timeseries.values()],
    datapoints,
    latestByInstance,
    ownDatapointBindingsByShape,
    datapointSourcesByShape,
    complete: Object.keys(incompleteByShape).length === 0,
    incompleteByShape,
  };
}

/** A reading as a binding value: the value, or its timestamp (ms). Missing stays missing. */
export function datapointValue(
  reading: Pick<LatestReading, "value" | "timestamp"> | null | undefined,
  timestamp: boolean
): RuleValue | undefined {
  if (!reading) return undefined;
  return timestamp ? reading.timestamp : toRuleValue(reading.value);
}

/**
 * `valuesByShape` with every datapoint-derived value taken from `readings` (a newer read of the
 * same series). Returns the input itself when no value changed.
 */
export function patchDatapointValues(
  valuesByShape: Readonly<BindingValuesByShape>,
  sources: Readonly<DatapointSourcesByShape>,
  readings: ReadonlyMap<string, Pick<LatestReading, "value" | "timestamp"> | null>
): BindingValuesByShape {
  let next: BindingValuesByShape | undefined;
  for (const [shapeKey, list] of Object.entries(sources)) {
    for (const source of list) {
      const series = instanceKey(source.series);
      if (!readings.has(series)) continue;
      const value = datapointValue(readings.get(series), source.part === "timestamp");
      const current = valuesByShape[shapeKey]?.[source.key];
      if (value === current) continue;
      next ??= { ...valuesByShape };
      const values = { ...(next[shapeKey] ?? {}) };
      if (value === undefined) delete values[source.key];
      else values[source.key] = value;
      next[shapeKey] = values;
    }
  }
  return next ?? (valuesByShape as BindingValuesByShape);
}
