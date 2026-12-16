import { buildCanvasShapeDmsExternalId } from "@/Blueprint/service/blueprint-dms-external-ids";
import type { BlueprintDefinition } from "@/Blueprint/typings";
import { checkExportComplete } from "@/Blueprint/utils/export-guard";
import { shapeLinkFromAttrs } from "@/Blueprint/utils/rule-targeting";
import {
  type ShapeDiff,
  type StoredInstance,
  collapseIndices,
  diffShapeTrees,
  flattenShapeTree,
  indexStoredInstances,
  instanceKey,
  tally,
} from "./compat-analysis";
import { checkAnnotationDiffs, checkCanvasDraws, checkPaintNeverSaved } from "./compat-checks";
import {
  type Category,
  type ClassifyContext,
  type Finding,
  type VersionFinding,
  classifyPayload,
  compareToBaseline,
  isSelectionWashLeaf,
} from "./compat-classify";
import type { PayloadDump } from "./compat-dump";
import type { Fixture, RunResult, UpsertItem } from "./compat-run";

/** Counts and categories only: nothing in here is customer text. */
export type Check = { name: string; ok: boolean; detail?: Record<string, number | string> };

export type CategoryCounts = Record<Category, number>;

export type BlueprintReport = {
  externalId: string;
  counts: Record<string, number>;
  load: {
    ms: number;
    writes: number;
    userNodeUpserts: number;
    userLookupsAnswered: number;
    unrecordedReads: number;
    fileUrlSheets: number;
    fileUrlSettled: number;
    fileUrlErrors: number;
  };
  /** The save payload (every item) against what is stored. */
  payload: {
    items: number;
    byCategory: CategoryCounts;
    repairs: Record<string, number>;
    equivalent: Record<string, number>;
    preexisting: Record<string, number>;
    unverified: Record<string, number>;
    unexpected: Record<string, number>;
  };
  /** Loaded shapes against exported shapes. */
  shapes: {
    byCategory: CategoryCounts;
    repairs: Record<string, number>;
    equivalent: Record<string, number>;
    preexisting: Record<string, number>;
    unverified: Record<string, number>;
    unexpected: Record<string, number>;
  };
  /** What an unchanged blueprint writes when saved (against the load baseline). */
  dirtySave: {
    items: number;
    deletes: number;
    byCategory: CategoryCounts;
    repairs: Record<string, number>;
    preexisting: Record<string, number>;
    unexpected: Record<string, number>;
    error?: string;
    /** Reads the saves made that the recording does not hold, answered empty. */
    unrecordedReads: Record<string, number>;
  };
  /** 1.1.0 against 1.2.0, when a 1.1.0 dump was given. */
  versionDiff?: {
    version: string;
    byCategory: Record<VersionFinding["category"], number>;
    repairs: Record<string, number>;
    unexpected: Record<string, number>;
    dirtyKeysOnlyIn120: number;
    dirtyKeysOnly110: number;
    shapeChangesOnlyIn120: Record<string, number>;
    shapeChangesOnly110: Record<string, number>;
  };
  checks: Check[];
};

const emptyCategories = (): CategoryCounts => ({
  identical: 0,
  equivalent: 0,
  repair: 0,
  preexisting: 0,
  unverified: 0,
  unexpected: 0,
});

function summarize(findings: readonly Finding[]) {
  const byCategory = emptyCategories();
  for (const f of findings) byCategory[f.category] += 1;
  const of = (category: Category, key: "signature" | "rule" = "signature") =>
    tally(
      findings
        .filter((f) => f.category === category)
        .map((f) => (key === "rule" ? (f.rule ?? f.signature) : f.signature))
    );
  return {
    byCategory,
    repairs: of("repair", "rule"),
    equivalent: of("equivalent", "rule"),
    preexisting: of("preexisting"),
    unverified: of("unverified"),
    unexpected: of("unexpected"),
  };
}

const DEFAULT_ATTRS: Record<string, unknown> = { rotation: 0, scaleX: 1, scaleY: 1 };

/** Loaded shapes against exported shapes, one finding per leaf difference. */
export function classifyShapeChanges(
  diffs: readonly ShapeDiff[],
  baselineSignatures: ReadonlySet<string> | undefined
): Finding[] {
  const findings: Finding[] = [];
  for (const d of diffs) {
    const where = `${d.className}/${String(d.type)}`;
    if (d.kind !== "changed") {
      findings.push({ category: "unexpected", signature: `${d.kind} ${where}`, key: d.id });
      continue;
    }
    for (const leaf of d.diffs) {
      const collapsed = collapseIndices(leaf.path);
      const signature = `${where}:${leaf.kind}:${collapsed}`;
      const attrKey = collapsed.replace(/^attrs\./, "");
      const full = `${d.id}|${leaf.kind}|${where}|${collapsed}`;
      let finding: Finding;
      if (
        collapsed.startsWith("attrs.") &&
        attrKey in DEFAULT_ATTRS &&
        (leaf.kind === "removed" || leaf.kind === "added") &&
        (leaf.before ?? leaf.after) === DEFAULT_ATTRS[attrKey]
      ) {
        finding = {
          category: "equivalent",
          signature,
          key: d.id,
          rule: "default value (rotation 0, scale 1) left out",
        };
      } else if (
        /^attrs\.(width|height)$/.test(collapsed) &&
        (leaf.before === 0 || (typeof leaf.before === "number" && !Number.isFinite(leaf.before)))
      ) {
        finding = { category: "repair", signature, key: d.id, rule: "broken size repaired" };
      } else if (
        collapsed === "attrs.locked" &&
        d.type === "GROUP" &&
        d.after?.attrs.wrapsFileId !== undefined
      ) {
        finding = {
          category: "repair",
          signature,
          key: d.id,
          rule: "stale lock dropped from a sheet wrapper",
        };
      } else if (
        collapsed === "attrs._originalAttrs" ||
        (d.before?.attrs._originalAttrs !== undefined &&
          typeof d.before.attrs._originalAttrs === "object" &&
          (attrKey in (d.before.attrs._originalAttrs as Record<string, unknown>) ||
            attrKey === "expression"))
      ) {
        finding = {
          category: "repair",
          signature,
          key: d.id,
          rule: "stale rule-paint base (_originalAttrs) no longer saved, its paint restored",
        };
      } else if (isSelectionWashLeaf(attrKey, leaf)) {
        finding = {
          category: "repair",
          signature,
          key: d.id,
          rule: "selection wash no longer saved",
        };
      } else if (baselineSignatures === undefined) {
        finding = { category: "unverified", signature, key: d.id };
      } else if (baselineSignatures.has(full)) {
        finding = { category: "preexisting", signature, key: d.id };
      } else {
        finding = { category: "unexpected", signature, key: d.id };
      }
      findings.push(finding);
    }
  }
  return findings;
}

const flatPairs = (shapeRuleGroups: BlueprintDefinition["shapeRuleGroups"]): Set<string> => {
  const pairs = new Set<string>();
  for (const [shapeId, groupIds] of Object.entries(shapeRuleGroups ?? {})) {
    for (const groupId of groupIds) pairs.add(`${shapeId}\u0000${groupId}`);
  }
  return pairs;
};

const FORBIDDEN_LOOK_MARKERS = ["_savedAttrs", "_originalAttrs", '"_look"', "lookName"];

/** Text and link attributes a shape must not lose. */
const PRESERVED_ATTR = /^attrs\.(text|coreAsset\w*|coreTimeseries\w*|link\w*|fileReference.*)$/;

function viewKeysOf(items: readonly UpsertItem[]): Set<string> {
  const views = new Set<string>();
  for (const item of items) {
    for (const s of item.sources ?? []) views.add(`${s.source.externalId}/${s.source.version}`);
  }
  return views;
}

export type EvaluateInput = {
  fixture: Fixture;
  run: RunResult;
  version: string;
  baseline?: PayloadDump;
  baselineVersion: string;
};

/** Everything the suite asserts, and the classification of every difference, for one blueprint. */
export async function evaluateBlueprint(input: EvaluateInput): Promise<BlueprintReport> {
  const { fixture, run, baseline } = input;
  const stored = indexStoredInstances(fixture.log);
  const checks: Check[] = [];
  const check = (name: string, ok: boolean, detail?: Check["detail"]) =>
    checks.push({ name, ok, ...(detail ? { detail } : {}) });

  // --- What the page does around the service
  const loadedFlat = flattenShapeTree(run.loaded.ornateShapes as never);
  const savedFlat = flattenShapeTree(run.toSave.ornateShapes as never);
  const exportedFlat = flattenShapeTree(run.exported as never);

  // --- Classification: payload against stored
  const repairedShapeExternalIds = new Set<string>();
  const before = flatPairs(run.loaded.shapeRuleGroups);
  for (const pair of flatPairs(run.reconciled.shapeRuleGroups)) {
    if (before.has(pair)) continue;
    const [shapeId] = pair.split("\u0000");
    repairedShapeExternalIds.add(await buildCanvasShapeDmsExternalId(run.externalId, shapeId));
  }
  const baselineItems = baseline
    ? new Map(baseline.fullUpserts.map((item) => [instanceKey(item), item]))
    : undefined;
  const ctx: ClassifyContext = {
    stored,
    ...(baselineItems ? { baseline: baselineItems } : {}),
    repairedShapeExternalIds,
    // The "unchanged save deletes nothing" check below makes sure each of these is a scope drop.
    deletedEdgeKeys: new Set(
      [...run.save.deletes, ...run.fullSave.deletes]
        .filter((d) => d.instanceType === "edge")
        .map(instanceKey)
    ),
  };
  const findings = classifyPayload(run.fullSave.upserts, ctx);
  const payload = summarize(findings);
  const dirty = summarize(classifyPayload(run.save.upserts, ctx));

  const shapeDiffs = diffShapeTrees(
    run.loaded.ornateShapes as never,
    run.toSave.ornateShapes as never
  );
  const shapeFindings = classifyShapeChanges(
    shapeDiffs,
    baseline ? new Set(baseline.shapeChanges) : undefined
  );
  const shapes = summarize(shapeFindings);

  // --- Nothing is lost
  const lostShapeIds = [...loadedFlat.keys()].filter((id) => !savedFlat.has(id));
  check("every shape id survives load, hydrate and export", lostShapeIds.length === 0, {
    lost: lostShapeIds.length,
    shapes: loadedFlat.size,
  });
  const lostAttrs = shapeDiffs.filter(
    (d) =>
      d.kind === "changed" &&
      d.diffs.some(
        (x) =>
          PRESERVED_ATTR.test(collapseIndices(x.path)) &&
          (x.kind === "removed" || x.kind === "changed")
      )
  );
  check(
    "no shape text or link (asset, time series, file) is lost or changed",
    lostAttrs.length === 0,
    {
      shapes: lostAttrs.length,
    }
  );
  const ruleGroupIds = new Set((run.toSave.ruleGroups ?? []).map((g) => g.id));
  const missingGroups = (run.loaded.ruleGroups ?? []).filter((g) => !ruleGroupIds.has(g.id));
  const loadedRules = (run.loaded.ruleGroups ?? []).reduce((n, g) => n + g.rules.length, 0);
  const savedRules = (run.toSave.ruleGroups ?? []).reduce((n, g) => n + g.rules.length, 0);
  check(
    "rule groups and rules are all still in the save",
    missingGroups.length === 0 && loadedRules === savedRules,
    { missingGroups: missingGroups.length, loadedRules, savedRules }
  );
  const assignmentsBefore = flatPairs(run.loaded.shapeRuleGroups);
  const assignmentsAfter = flatPairs(run.toSave.shapeRuleGroups);
  const lostAssignments = [...assignmentsBefore].filter((p) => !assignmentsAfter.has(p));
  // A linked shape's groups are derived from the groups' scope (1.4.0), so a pair the scope
  // doesn't give it is dropped on purpose (a time series group on an asset shape, an asset group on
  // a chip). An unlinked shape's stored groups are all it has: losing one of those is a loss.
  const isLinkedShape = (shapeId: string) => {
    const attrs = loadedFlat.get(shapeId)?.attrs;
    return (
      attrs !== undefined && shapeLinkFromAttrs(attrs as Record<string, unknown>) !== undefined
    );
  };
  const derivedDrops = lostAssignments.filter((p) => isLinkedShape(p.split("\u0000")[0]));
  const lostOnOtherShapes = lostAssignments.filter((p) => !isLinkedShape(p.split("\u0000")[0]));
  /** Edge ids end in `_shape_<shapeId>_<groupId>`: the deletes the derived scope accounts for. */
  const derivedDropSuffixes = derivedDrops.map((p) => {
    const [shapeId, groupId] = p.split("\u0000");
    return `_shape_${shapeId}_${groupId}`;
  });
  const isDerivedDrop = (externalId: string | undefined) =>
    !!externalId && derivedDropSuffixes.some((suffix) => externalId.endsWith(suffix));
  check("no shape rule group assignment is lost", lostOnOtherShapes.length === 0, {
    lost: lostAssignments.length,
    droppedByScope: derivedDrops.length,
    lostOnUnlinkedShapes: lostOnOtherShapes.length,
    before: assignmentsBefore.size,
    gained: [...assignmentsAfter].filter((p) => !assignmentsBefore.has(p)).length,
  });
  const loadedSheets = [...loadedFlat.values()].filter((s) => s.attrs.type === "FILE_URL");
  const lostSheets = loadedSheets.filter((s) => !savedFlat.has(s.id));
  check("every sheet (document) is still on the blueprint", lostSheets.length === 0, {
    sheets: loadedSheets.length,
    lost: lostSheets.length,
  });

  const payloadKeys = new Set(run.fullSave.upserts.map(instanceKey));
  const payloadViews = viewKeysOf(run.fullSave.upserts);
  const edgeTypes = new Set(
    run.fullSave.upserts.filter((i) => i.instanceType === "edge").map((i) => i.type?.externalId)
  );
  const baselineKeys = baseline ? new Set(baseline.fullUpserts.map(instanceKey)) : undefined;
  const lostNodes = [...stored.values()].filter(
    (s) =>
      s.instanceType === "node" &&
      Object.keys(s.views).some((v) => payloadViews.has(v) && v !== "BlueprintUser/v1") &&
      !payloadKeys.has(instanceKey(s))
  );
  const lostEdges = [...stored.values()].filter(
    (s) =>
      s.instanceType === "edge" &&
      edgeTypes.has(s.type?.externalId) &&
      !payloadKeys.has(instanceKey(s))
  );
  // Stored items the save leaves alone are the library's or were pruned on load; only those that
  // 1.1.0 did write and 1.2.0 does not would be a regression.
  const lostOnlyNow = (list: StoredInstance[]) =>
    baselineKeys ? list.filter((s) => baselineKeys.has(instanceKey(s))) : list;
  // Library rule groups, bundles and their members belong to the Rule Library: a blueprint save no
  // longer writes them (1.4.0). Edges the derived scope drops are deleted on purpose.
  const isLibraryNode = (s: StoredInstance) =>
    Object.entries(s.views).some(
      ([view, props]) =>
        /^BlueprintRule(Group|Bundle)\//.test(view) &&
        (props as { isGlobal?: unknown }).isGlobal === true
    );
  const isLibraryBundleEdge = (s: StoredInstance) => {
    if (s.type?.externalId !== "bundle.hasRuleGroup" || !s.startNode) return false;
    const bundle = stored.get(instanceKey(s.startNode));
    return bundle !== undefined && isLibraryNode(bundle);
  };
  const lostNodesNow = lostOnlyNow(lostNodes).filter((s) => !isLibraryNode(s));
  const lostEdgesNow = lostOnlyNow(lostEdges).filter(
    (s) => !isLibraryBundleEdge(s) && !isDerivedDrop(s.externalId)
  );
  check(
    "every stored node and edge that 1.1.0 would write is in the save payload",
    lostNodesNow.length === 0 && lostEdgesNow.length === 0,
    {
      lostNodes: lostNodesNow.length,
      lostEdges: lostEdgesNow.length,
      leftAloneAsIn110: baselineKeys
        ? lostNodes.length + lostEdges.length - lostNodesNow.length - lostEdgesNow.length
        : 0,
      ...Object.fromEntries(
        Object.entries(tally(lostEdges.map((s) => s.type?.externalId ?? "edge"))).map(([k, v]) => [
          `not written: edge ${k}`,
          v,
        ])
      ),
      ...Object.fromEntries(
        Object.entries(
          tally(lostNodes.flatMap((s) => Object.keys(s.views).filter((v) => payloadViews.has(v))))
        ).map(([k, v]) => [`not written: node ${k}`, v])
      ),
    }
  );

  // --- Nothing is written that must not be
  const payloadJson = run.fullSave.upserts.map((i) => JSON.stringify(i));
  const archivedWrites = run.fullSave.upserts.filter((i) =>
    (i.sources ?? []).some((s) => "isArchived" in s.properties)
  );
  const dirtyArchived = run.save.upserts.filter((i) =>
    (i.sources ?? []).some((s) => "isArchived" in s.properties)
  );
  check("isArchived is never written", archivedWrites.length + dirtyArchived.length === 0, {
    items: archivedWrites.length + dirtyArchived.length,
  });
  let lookWrites = 0;
  for (const [i, json] of payloadJson.entries()) {
    const item = run.fullSave.upserts[i];
    const storedJson = JSON.stringify(stored.get(instanceKey(item))?.views ?? {});
    if (FORBIDDEN_LOOK_MARKERS.some((m) => json.includes(m) && !storedJson.includes(m))) {
      lookWrites += 1;
    }
  }
  check("no look, rule paint or hover wash attribute is in the save payload", lookWrites === 0, {
    items: lookWrites,
  });
  const commentWrites = run.fullSave.upserts.filter((i) =>
    (i.sources ?? []).some((s) => s.source.externalId.startsWith("BlueprintComment"))
  );
  const everyDelete = [...run.save.deletes, ...run.fullSave.deletes];
  const allDeletes = everyDelete.filter(
    (d) => !(d.instanceType === "edge" && isDerivedDrop(d.externalId))
  );
  check(
    "an unchanged save deletes nothing but links the scope drops, and leaves comments alone",
    allDeletes.length === 0 && commentWrites.length === 0,
    {
      deletes: allDeletes.length,
      scopeDrops: everyDelete.length - allDeletes.length,
      commentItems: commentWrites.length,
    }
  );
  const otherWrites = run.save.otherWrites.length + run.fullSave.otherWrites.length;
  check("an unchanged save writes no files", otherWrites === 0, { writes: otherWrites });

  // --- Opening
  check("a plain load writes nothing but the user node", run.loadWrites.length === 0, {
    writes: run.loadWrites.length,
    userNodeUpserts: run.loadUserNodeUpserts,
  });
  check("every read of the load is in the recording", run.loadUnmatchedReads.length === 0, {
    unrecorded: run.loadUnmatchedReads.length,
  });
  const v9Usage = fixture.log.filter((c) =>
    /BlueprintComment\/v4|"BlueprintComment","version":"v4"/.test(JSON.stringify(c.args))
  );
  const v9Payload = payloadJson.filter((j) => j.includes('"BlueprintComment"'));
  check(
    "the v8 fallback is used: BlueprintComment v4 is never read or written",
    v9Usage.length + v9Payload.length === 0,
    {
      reads: v9Usage.length,
      writes: v9Payload.length,
    }
  );
  check(
    "the save guard does not refuse the unchanged save",
    !run.save.error && !run.fullSave.error,
    {
      ...(run.save.error ? { saveError: run.save.error.name } : {}),
      ...(run.fullSave.error ? { fullSaveError: run.fullSave.error.name } : {}),
    }
  );
  const guard = checkExportComplete({
    externalId: run.externalId,
    exportedShapes: run.exported,
    exportFailedCount: 0,
    base: run.reconciled,
    lastSaved: run.loaded,
    canvasLoadSettled: true,
    canUndo: false,
    ruleLoadComplete: run.service.isRuleLoadComplete(run.externalId),
  });
  check("the page's export guard accepts the unchanged export", guard.ok, {
    ...(guard.ok ? {} : { refused: guard.kind }),
  });
  // Through JSON, as DMS sees them: a function in a list is the same `null` in both.
  const asJson = (shapes: unknown): never => JSON.parse(JSON.stringify(shapes ?? [])) as never;
  const reExportDiffs = diffShapeTrees(
    asJson(run.toSave.ornateShapes),
    asJson(run.reExported)
  ).flatMap((d) =>
    d.kind === "changed" ? d.diffs.map((x) => `${d.kind} ${collapseIndices(x.path)}`) : [d.kind]
  );
  check(
    "loading the exported blueprint and exporting again changes nothing",
    reExportDiffs.length === 0,
    {
      differences: reExportDiffs.length,
      ...Object.fromEntries(
        Object.entries(tally(reExportDiffs)).map(([k, v]) => [`again ${k}`, v])
      ),
    }
  );
  const savedIds = new Set(savedFlat.keys());
  const exportedIds = new Set(exportedFlat.keys());
  check(
    "the page saves every exported shape",
    [...exportedIds].every((id) => savedIds.has(id)),
    {
      exported: exportedIds.size,
      saved: savedIds.size,
    }
  );

  // --- 1.2.0-only behaviour on the hydrated canvas
  const annotations = checkAnnotationDiffs(run.ornate);
  check(
    "diagram boxes without an annotation record are never Moved or Asset changed",
    annotations.moved === 0 && annotations.assetChanged === 0 && annotations.addedOrRemoved === 0,
    {
      sheets: annotations.sheets,
      boxes: annotations.boxes,
      withRecord: annotations.boxesWithRecord,
      withoutRecord: annotations.boxesWithoutRecord,
      moved: annotations.moved,
      assetChanged: annotations.assetChanged,
      addedOrRemoved: annotations.addedOrRemoved,
    }
  );
  const draws = checkCanvasDraws(run.ornate);
  check("every layer draws its scene and hit graph without an error", draws.errors === 0, {
    errors: draws.errors,
    ...Object.fromEntries(Object.entries(draws.messages).map(([k, v]) => [`draw ${k}`, v])),
  });
  const paint = checkPaintNeverSaved(run.ornate);
  check("looks, rule paint and hover wash never reach the export", paint.changedShapes === 0, {
    painted: paint.painted,
    changedShapes: paint.changedShapes,
    ...Object.fromEntries(Object.entries(paint.signatures).map(([k, v]) => [`paint ${k}`, v])),
  });

  // --- 1.1.0 against 1.2.0
  let versionDiff: BlueprintReport["versionDiff"];
  if (baseline && baselineItems) {
    const found = compareToBaseline(run.fullSave.upserts, baselineItems, ctx);
    const byCategory = { repair: 0, unexpected: 0 };
    for (const f of found) byCategory[f.category] += 1;
    const dirty120 = new Set(run.save.upserts.map(instanceKey));
    const dirty110 = new Set(baseline.dirtyUpsertKeys);
    const sigs120 = new Set(shapeChangeSignaturesOf(shapeDiffs));
    const sigs110 = new Set(baseline.shapeChanges);
    const stripId = (s: string) => s.split("|").slice(1).join("|");
    versionDiff = {
      version: input.baselineVersion,
      byCategory,
      repairs: tally(
        found.filter((f) => f.category === "repair").map((f) => f.rule ?? f.signature)
      ),
      unexpected: tally(found.filter((f) => f.category === "unexpected").map((f) => f.signature)),
      dirtyKeysOnlyIn120: [...dirty120].filter((k) => !dirty110.has(k)).length,
      dirtyKeysOnly110: [...dirty110].filter((k) => !dirty120.has(k)).length,
      shapeChangesOnlyIn120: tally([...sigs120].filter((s) => !sigs110.has(s)).map(stripId)),
      shapeChangesOnly110: tally([...sigs110].filter((s) => !sigs120.has(s)).map(stripId)),
    };
    check(
      `1.2.0 writes nothing unexplained that ${input.baselineVersion} would not`,
      byCategory.unexpected === 0,
      { unexpected: byCategory.unexpected, repairs: byCategory.repair }
    );
  }

  // --- Classification must leave nothing unexplained
  check(
    "an unchanged save writes only intended repairs and what 1.1.0 writes too",
    dirty.byCategory.unexpected === 0 && dirty.byCategory.unverified === 0,
    {
      items: run.save.upserts.length,
      repairs: dirty.byCategory.repair,
      preexisting: dirty.byCategory.preexisting,
      unexpected: dirty.byCategory.unexpected,
      unverified: dirty.byCategory.unverified,
    }
  );
  const unexpected = payload.byCategory.unexpected + shapes.byCategory.unexpected;
  check(
    "every difference from what is stored is identical, equivalent or an intended repair or pre-existing",
    unexpected === 0,
    {
      payloadUnexpected: payload.byCategory.unexpected,
      shapeUnexpected: shapes.byCategory.unexpected,
      unverified: payload.byCategory.unverified + shapes.byCategory.unverified,
    }
  );

  const flat = [...loadedFlat.values()];
  return {
    externalId: run.externalId,
    counts: {
      storedInstances: stored.size,
      shapes: loadedFlat.size,
      exportedShapes: exportedFlat.size,
      sheets: loadedSheets.length,
      ruleGroups: run.loaded.ruleGroups?.length ?? 0,
      rules: loadedRules,
      ruleBundles: run.loaded.ruleBundles?.length ?? 0,
      shapeRuleGroupAssignments: assignmentsBefore.size,
      assignmentsGainedByReconcile: [...flatPairs(run.reconciled.shapeRuleGroups)].filter(
        (p) => !assignmentsBefore.has(p)
      ).length,
      assetLinkedShapes: flat.filter((s) => s.attrs.coreAssetExternalId !== undefined).length,
      timeSeriesShapes: flat.filter((s) => s.attrs.coreTimeseriesExternalId !== undefined).length,
      payloadItems: run.fullSave.upserts.length,
      payloadEdges: run.fullSave.upserts.filter((i) => i.instanceType === "edge").length,
    },
    load: {
      ms: run.loadMs,
      writes: run.loadWrites.length,
      userNodeUpserts: run.loadUserNodeUpserts,
      userLookupsAnswered: run.replay.stats.userLookups,
      unrecordedReads: run.loadUnmatchedReads.length,
      fileUrlSheets: run.fileUrlSettled.total,
      fileUrlSettled: run.fileUrlSettled.settled,
      fileUrlErrors: run.fileUrlSettled.errors,
    },
    payload: { items: run.fullSave.upserts.length, ...payload },
    shapes,
    dirtySave: {
      items: run.save.upserts.length,
      deletes: run.save.deletes.length,
      byCategory: dirty.byCategory,
      repairs: dirty.repairs,
      preexisting: dirty.preexisting,
      unexpected: dirty.unexpected,
      unrecordedReads: tally(run.saveUnrecordedReads),
      ...(run.save.error ? { error: run.save.error.name } : {}),
    },
    ...(versionDiff ? { versionDiff } : {}),
    checks,
  };
}

function shapeChangeSignaturesOf(diffs: readonly ShapeDiff[]): string[] {
  return diffs.flatMap((d) =>
    d.kind === "changed"
      ? d.diffs.map(
          (x) => `${d.id}|${x.kind}|${d.className}/${String(d.type)}|${collapseIndices(x.path)}`
        )
      : [`${d.id}|${d.kind}|${d.className}/${String(d.type)}|`]
  );
}

/** What the older version would write for a blueprint, against what is stored (counts only). */
export type BaselineReport = {
  externalId: string;
  payloadItems: number;
  payloadEdges: number;
  /** What an unchanged save writes: items, deletes and the error it threw. */
  dirtySave: { items: number; deletes: number; error?: string };
  fullSaveError?: string;
  /** The older version's payload against stored data. `preexisting` here means 1.2.0 writes the same. */
  payload: ReturnType<typeof summarize>;
  /** Shape changes between load and export, by kind (no shape ids). */
  shapeChanges: Record<string, number>;
};

export async function describeBaseline(
  fixture: Fixture,
  baseline: PayloadDump,
  current: readonly UpsertItem[]
): Promise<BaselineReport> {
  const stored = indexStoredInstances(fixture.log);
  const ctx: ClassifyContext = {
    stored,
    baseline: new Map(current.map((item) => [instanceKey(item), item])),
    repairedShapeExternalIds: new Set<string>(),
  };
  return {
    externalId: baseline.externalId,
    payloadItems: baseline.fullUpserts.length,
    payloadEdges: baseline.fullUpserts.filter((i) => i.instanceType === "edge").length,
    dirtySave: {
      items: baseline.dirtyUpsertKeys.length,
      deletes: baseline.dirtyDeletes.length,
      ...(baseline.dirtyError ? { error: baseline.dirtyError.name } : {}),
    },
    ...(baseline.fullError ? { fullSaveError: baseline.fullError.name } : {}),
    payload: summarize(classifyPayload(baseline.fullUpserts, ctx)),
    shapeChanges: tally(baseline.shapeChanges.map((s) => s.split("|").slice(1).join("|"))),
  };
}
