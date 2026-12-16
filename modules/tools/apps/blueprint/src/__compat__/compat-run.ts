import BlueprintDMSService from "@/Blueprint/service/blueprint-dms.service";
import type { BlueprintDefinition, User } from "@/Blueprint/typings";
import {
  mergeSuppressedDiagramAnnotationIdsIntoExport,
  restyleLegacyDiagramAnnotationMarkersOnStage,
  stampSuppressedDiagramAnnotationsFromOrnateShapes,
} from "@/Blueprint/utils/annotation-canvas";
import * as ruleThresholds from "@/Blueprint/utils/rule-thresholds";
import { partitionSaveableShapes, sanitizeShapesForSave } from "@/Blueprint/utils/save-robustness";
import { CogniteOrnate, type OrnateExport } from "@/ornate/ornate";
import { mountOrnateContainer } from "@/test-utils/konva-mock";
import type { CapturedWrite, RecordedCall, ReplayClient } from "./replay-client";
import { createReplayClient, describeRead } from "./replay-client";

/** The identity the export ran as: the user-node upsert it triggers is answered, not written. */
export const COMPAT_USER: User = { email: "compat-export", role: "superuser" };

export type Fixture = {
  externalId: string;
  name: string;
  ok: boolean;
  error?: string;
  log: RecordedCall[];
};

export type UpsertItem = {
  instanceType: "node" | "edge";
  space: string;
  externalId: string;
  type?: { space: string; externalId: string };
  startNode?: { space: string; externalId: string };
  endNode?: { space: string; externalId: string };
  sources?: Array<{
    source: { externalId: string; version: string };
    properties: Record<string, unknown>;
  }>;
};

export type DeleteItem = { instanceType: "node" | "edge"; space: string; externalId: string };

export type SaveCapture = {
  /** Error the save threw (its class name and message), if any. */
  error?: { name: string; message: string };
  upserts: UpsertItem[];
  deletes: DeleteItem[];
  /** Everything else the save tried to write (files, ...). */
  otherWrites: CapturedWrite[];
};

export type RunResult = {
  externalId: string;
  loadMs: number;
  loaded: BlueprintDefinition;
  /** The definition after the page's load-time reconciliation, before hydration. */
  reconciled: BlueprintDefinition;
  /** The load step changed rule assignments or recovered tags (an intended repair). */
  loadScopeChanged: boolean;
  exported: OrnateExport;
  /** What the page hands to `save()`. */
  toSave: BlueprintDefinition;
  fileUrlSettled: { total: number; settled: number; errors: number };
  /** The export after loading the first export into a fresh canvas and exporting again. */
  reExported: BlueprintDefinition["ornateShapes"];
  replay: ReplayClient;
  service: BlueprintDMSService;
  loadWrites: CapturedWrite[];
  loadUserNodeUpserts: number;
  loadUnmatchedReads: Array<{ path: string; args: unknown }>;
  /** Reads only the saves made that the recording does not hold (answered empty), described. */
  saveUnrecordedReads: string[];
  ornate: CogniteOrnate;
  /** `save(toSave)`, as autosave after an edit that changed nothing would send. */
  save: SaveCapture;
  /** `save(toSave, { forceFullSave: true })`: every item the blueprint is made of. */
  fullSave: SaveCapture;
};

function captureSince(replay: ReplayClient, from: number, error?: unknown): SaveCapture {
  const upserts: UpsertItem[] = [];
  const deletes: DeleteItem[] = [];
  const otherWrites: CapturedWrite[] = [];
  for (const write of replay.writes.slice(from)) {
    if (write.path === "instances.upsert") {
      const items = ((write.args as unknown[])[0] as { items?: UpsertItem[] })?.items ?? [];
      upserts.push(...items);
    } else if (write.path === "instances.delete") {
      deletes.push(...(((write.args as unknown[])[0] as DeleteItem[]) ?? []));
    } else {
      otherWrites.push(write);
    }
  }
  return {
    ...(error
      ? {
          error: {
            name: error instanceof Error ? error.constructor.name : "Error",
            message: error instanceof Error ? error.message : String(error),
          },
        }
      : {}),
    upserts,
    deletes,
    otherWrites,
  };
}

const tick = () => new Promise<void>((resolve) => setTimeout(resolve, 0));

type Hydrated = {
  ornate: CogniteOrnate;
  fileUrlSettled: RunResult["fileUrlSettled"];
};

/**
 * Puts the shapes on a headless canvas the way `BlueprintPage` does when it loads a blueprint:
 * documents first, the rest in batches of 150, then the z-order sort and the legacy annotation
 * marker restyle. Annotation fetches from CDF answer with no annotations.
 */
export async function hydrateOrnate(
  definition: BlueprintDefinition,
  hostId: string
): Promise<Hydrated> {
  mountOrnateContainer(hostId);
  const ornate = new CogniteOrnate({ container: `#${hostId}` });
  const shapes = (definition.ornateShapes ?? []) as OrnateExport;
  const fileUrlShapes = shapes.filter((s) => (s.attrs as { type?: string })?.type === "FILE_URL");
  const otherShapes = shapes.filter((s) => (s.attrs as { type?: string })?.type !== "FILE_URL");
  const skipAnnotationsOnLoad = otherShapes.some(
    (s) => (s.attrs as { name?: string } | undefined)?.name === "drawing"
  );

  let settled = 0;
  let errors = 0;
  const settle = () => {
    settled += 1;
  };
  const fileUrl = {
    // The stubbed rasterizer reads the page count from the buffer's length.
    getURLFunc: async (config: object) =>
      new ArrayBuffer(Math.max(1, Number((config as { PDFMaxPages?: unknown }).PDFMaxPages) || 1)),
    getAnnotationsFunc: async () => [],
    onLoadListeners: [settle],
    onErrorListeners: [
      () => {
        errors += 1;
        settle();
      },
    ],
    skipAnnotationsOnLoad,
  };
  ornate.registerFileUrlExplodeMerge({ getURLFunc: fileUrl.getURLFunc });
  ornate.defaultStyleAttributesByOrnateShapeId =
    definition.defaultStyleAttributesByOrnateShapeId ?? {};

  stampSuppressedDiagramAnnotationsFromOrnateShapes(ornate.stage, shapes);
  ornate.load(fileUrlShapes, { fileUrl } as never);
  await tick();
  const BATCH_SIZE = 150;
  for (let i = 0; i < otherShapes.length; i += BATCH_SIZE) {
    ornate.import(otherShapes.slice(i, i + BATCH_SIZE), { fileUrl } as never);
    await tick();
  }
  ornate.sortByZOrder();
  restyleLegacyDiagramAnnotationMarkersOnStage(ornate.stage);

  const deadline = Date.now() + 15_000;
  while (settled < fileUrlShapes.length && Date.now() < deadline) await tick();
  await tick();
  return { ornate, fileUrlSettled: { total: fileUrlShapes.length, settled, errors } };
}

/** The `BlueprintDefinition` the page hands to `save()` for an unchanged blueprint. */
export function buildSavePayloadDefinition(
  base: BlueprintDefinition,
  ornate: CogniteOrnate
): { definition: BlueprintDefinition; exported: OrnateExport } {
  const exported = ornate.export() ?? [];
  const merged = mergeSuppressedDiagramAnnotationIdsIntoExport(exported, base.ornateShapes);
  const cleaned = sanitizeShapesForSave(merged);
  const partition = partitionSaveableShapes(cleaned.shapes);
  return {
    exported,
    definition: {
      ...base,
      ornateShapes: partition.shapes,
      defaultStyleAttributesByOrnateShapeId: ornate.defaultStyleAttributesByOrnateShapeId,
    },
  };
}

type ShapeRuleGroupsStep = (
  blueprint: BlueprintDefinition
) => BlueprintDefinition["shapeRuleGroups"] | null;
type ScopeModule = {
  applyRuleScope?: (
    blueprint: BlueprintDefinition,
    kinds: ReadonlyMap<string, unknown>
  ) => Pick<BlueprintDefinition, "ruleGroups" | "shapeRuleGroups">;
};
type KindsModule = {
  loadRuleViewKinds?: (
    client: ReplayClient["client"],
    ruleGroups: BlueprintDefinition["ruleGroups"]
  ) => Promise<ReadonlyMap<string, unknown>>;
};
// Looked up by glob: the same harness also runs against older trees that lack these modules.
const scopeModule = Object.values(
  import.meta.glob<ScopeModule>("../Blueprint/utils/rule-targeting.ts", { eager: true })
)[0];
const kindsModule = Object.values(
  import.meta.glob<KindsModule>("../utils/cdf/data-sources/catalog.ts", { eager: true })
)[0];

/**
 * The page's load step on the rule assignments: since 1.4.0 the scope step (lost tags recovered,
 * linked shapes' groups derived); before that, the time series and linked-drawing reconciles. The
 * rule views' definitions are not in the recordings, so they read as unknown (kinds by view name).
 */
async function applyLoadScopeStep(
  replay: ReplayClient,
  blueprint: BlueprintDefinition
): Promise<boolean> {
  const before = JSON.stringify([blueprint.shapeRuleGroups, blueprint.ruleGroups]);
  const changed = () =>
    JSON.stringify([blueprint.shapeRuleGroups, blueprint.ruleGroups]) !== before;
  const applyRuleScope = scopeModule?.applyRuleScope;
  const loadRuleViewKinds = kindsModule?.loadRuleViewKinds;
  if (applyRuleScope && loadRuleViewKinds) {
    replay.setUnrecordedReadMode("empty");
    const kinds = await loadRuleViewKinds(replay.client, blueprint.ruleGroups).catch(
      () => new Map<string, unknown>()
    );
    replay.setUnrecordedReadMode("throw");
    const scoped = applyRuleScope(blueprint, kinds);
    blueprint.ruleGroups = scoped.ruleGroups;
    blueprint.shapeRuleGroups = scoped.shapeRuleGroups;
    return changed();
  }
  const legacy = ruleThresholds as Record<string, unknown>;
  for (const name of [
    "reconcileTsShapeRuleGroupAssignments",
    "reconcileAssetLinkedDrawingRuleGroups",
  ]) {
    const step = legacy[name] as ShapeRuleGroupsStep | undefined;
    const next = step?.(blueprint) ?? null;
    if (next) blueprint.shapeRuleGroups = next;
  }
  return changed();
}

/** Loads a fixture through the real service, hydrates it, exports it and captures both saves. */
export async function runBlueprint(fixture: Fixture, hostId: string): Promise<RunResult> {
  const replay = createReplayClient(fixture.log);
  const service = new BlueprintDMSService(replay.client, COMPAT_USER);

  const started = Date.now();
  const { definition } = await service.load(fixture.externalId);
  const loadMs = Date.now() - started;
  const loadWrites = [...replay.writes];
  const loadUserNodeUpserts = replay.userNodeUpserts.length;
  const loadUnmatchedReads = [...replay.stats.unmatched];
  const loaded = structuredClone(definition);

  // `useFetchBlueprintDefinition` runs its scope step after the service load.
  const reconciled = definition;
  const loadScopeChanged = await applyLoadScopeStep(replay, reconciled);

  const { ornate, fileUrlSettled } = await hydrateOrnate(reconciled, hostId);
  const { definition: toSave, exported } = buildSavePayloadDefinition(reconciled, ornate);

  // Loading what the page would save must give the very same canvas (no autosave churn).
  const second = await hydrateOrnate(
    { ...reconciled, ornateShapes: structuredClone(toSave.ornateShapes) },
    `${hostId}-again`
  );
  const reExported =
    buildSavePayloadDefinition(reconciled, second.ornate).definition.ornateShapes ?? [];
  second.ornate.destroy();

  replay.setWriteMode("capture");
  // The export only ran a load: the steps only a save runs (legacy clean-up lookups) find nothing.
  replay.setUnrecordedReadMode("empty");
  const unrecordedBeforeSave = replay.stats.unmatched.length;
  const beforeSave = replay.writes.length;
  let saveError: unknown;
  try {
    await service.save(toSave);
  } catch (error) {
    saveError = error;
  }
  const save = captureSince(replay, beforeSave, saveError);

  const beforeFull = replay.writes.length;
  let fullError: unknown;
  try {
    await service.save(toSave, { forceFullSave: true });
  } catch (error) {
    fullError = error;
  }
  const fullSave = captureSince(replay, beforeFull, fullError);
  const saveUnrecordedReads = replay.stats.unmatched
    .slice(unrecordedBeforeSave)
    .map((read) => describeRead(read.path, read.args));

  return {
    externalId: fixture.externalId,
    loadMs,
    loaded,
    reconciled,
    loadScopeChanged,
    exported,
    toSave,
    fileUrlSettled,
    reExported,
    replay,
    service,
    loadWrites,
    loadUserNodeUpserts,
    loadUnmatchedReads,
    saveUnrecordedReads,
    ornate,
    save,
    fullSave,
  };
}
