import type { BlueprintDefinition, RuleBundle, RuleGroup } from "@/Blueprint/typings";
import { type KnownViewKinds, normalizeAsLoaded } from "@/Blueprint/utils/blueprint-load-normalize";
import {
  type DraftItem,
  type IndexedFields,
  SCALAR_FIELDS,
  type ScalarField,
  hashValue,
  indexFields,
  indexShapes,
  isDrawingWrapperShape,
  shapeId,
} from "@/Blueprint/utils/pending-save/draft-base";
import type { PendingSaveDraft } from "@/Blueprint/utils/pending-save/draft-store";
import { hasDerivedAssignments, linkedShapes } from "@/Blueprint/utils/rule-targeting";
import { withoutToggleFlags } from "@/Blueprint/utils/rule-toggle-utils";
import type { OrnateShapeObject } from "@/ornate/ornate";

/** An item both the draft and the server changed, differently. */
export type RestoreConflict = {
  key: string;
  label: string;
  kind: "shape" | "field";
  /** The user's version (undefined = the user deleted it). */
  local: unknown;
  /** The version on the server now (undefined = someone deleted it). */
  server: unknown;
};

export type MergeOptions = {
  /** The load fell back to the "does not exist yet" placeholder. */
  serverIsMissing?: boolean;
  /** Conflict keys where the user chose the server's version. */
  loseKeys?: ReadonlySet<string>;
  /**
   * Kind of every rule view, when known: both sides are then compared with the scope as a load
   * gives it (`normalizeAsLoaded`), and the merged result gets it too.
   */
  kinds?: KnownViewKinds;
};

export type MergeResult = {
  merged: BlueprintDefinition;
  conflicts: RestoreConflict[];
  /** Items the user changed that the merged definition now carries (and DMS does not). */
  restoredCount: number;
  /** True when the draft changes nothing on the server (it already saved, or is empty). */
  nothingToRestore: boolean;
  /** Set when the draft must not be restored; the server definition is returned unchanged. */
  discarded?: "server-missing";
};

type Picked<T> = {
  /** Final items in order. */
  items: DraftItem<T>[];
  /** Per key: the user's item and the server's item, for callers that merge deeper. */
  sides: Map<string, { local?: DraftItem<T>; server?: DraftItem<T> }>;
  conflicts: RestoreConflict[];
  restored: number;
};

/**
 * Fields a load repairs (order numbers, recovered tags): `withFieldsOf(target, source)` is `target`
 * with `source`'s values of those fields. Lets an item the user edited take the server's repaired
 * values, when the user did not change those fields and the server changed nothing else.
 */
type RepairFields<T> = {
  withFieldsOf: (target: T, source: T) => T;
  hashOf: (value: T) => string;
};

type MergeContext<T = unknown> = {
  base: Record<string, string>;
  keepServer: (key: string) => boolean;
  loseKeys: ReadonlySet<string>;
  kind: RestoreConflict["kind"];
  /** Per key: the user's item before normalisation (older bases hashed that form). */
  localRaw?: ReadonlyMap<string, DraftItem<T>>;
  repairFields?: RepairFields<T>;
};

/** A rule group's repaired fields: its order, its rules' order and its recovered tags. */
const RULE_GROUP_REPAIRS: RepairFields<RuleGroup> = {
  withFieldsOf: (target, source) => {
    const priorities = new Map((source.rules ?? []).map((rule) => [rule.id, rule.priority]));
    return {
      ...target,
      displayOrder: source.displayOrder,
      tags: source.tags,
      ...(target.rules
        ? {
            rules: target.rules.map((rule) =>
              priorities.has(rule.id) ? { ...rule, priority: priorities.get(rule.id) } : rule
            ),
          }
        : {}),
    };
  },
  hashOf: (group) => hashValue(withoutToggleFlags(group)),
};

/** A bundle's repaired fields: its order, its members' order and the tags a load now reads. */
const RULE_BUNDLE_REPAIRS: RepairFields<RuleBundle> = {
  withFieldsOf: (target, source) => {
    const mine = target.ruleGroupIds ?? [];
    const theirs = source.ruleGroupIds ?? [];
    const sameMembers = mine.length === theirs.length && mine.every((id) => theirs.includes(id));
    return {
      ...target,
      displayOrder: source.displayOrder,
      tags: source.tags,
      ...(sameMembers ? { ruleGroupIds: theirs } : {}),
    };
  },
  hashOf: (bundle) => hashValue(withoutToggleFlags(bundle)),
};

/** The item's hash matches the base: as it is now, or as older builds hashed it. */
function matchesBase(item: DraftItem | undefined, raw: DraftItem | undefined, base: string | null) {
  if (!item) return base === null;
  return (
    item.hash === base ||
    item.legacyHash === base ||
    (raw !== undefined && (raw.hash === base || raw.legacyHash === base))
  );
}

/**
 * The user's item with the server's repaired fields, when the server's only change since the base
 * is in those fields and the user did not touch them: the base is then exactly the server's item
 * with the user's values of those fields (its hash proves it).
 */
function withServerRepairs<T>(
  l: DraftItem<T>,
  raw: DraftItem<T> | undefined,
  s: DraftItem<T>,
  base: string | null,
  repair: RepairFields<T> | undefined
): DraftItem<T> | undefined {
  if (!repair || base === null) return undefined;
  for (const mine of raw ? [raw.value, l.value] : [l.value]) {
    if (repair.hashOf(repair.withFieldsOf(s.value, mine)) !== base) continue;
    const value = repair.withFieldsOf(l.value, s.value);
    return { ...l, value, hash: repair.hashOf(value), legacyHash: undefined };
  }
  return undefined;
}

/**
 * Three-way merge of two keyed item lists against the base hashes: a side "changed" an item when
 * its hash differs from the base (added, edited or deleted). Items compare as a load gives them,
 * so a difference that is only a load repair is no change.
 */
function mergeItems<T>(
  local: DraftItem<T>[],
  server: DraftItem<T>[],
  ctx: MergeContext<T>
): Picked<T> {
  const serverByKey = new Map(server.map((i) => [i.key, i]));
  const localByKey = new Map(local.map((i) => [i.key, i]));
  const keys = [
    ...local.map((i) => i.key),
    ...server.filter((i) => !localByKey.has(i.key)).map((i) => i.key),
  ];
  const out: Picked<T> = { items: [], sides: new Map(), conflicts: [], restored: 0 };

  for (const key of keys) {
    const l = localByKey.get(key);
    const s = serverByKey.get(key);
    out.sides.set(key, { local: l, server: s });
    const baseHash = ctx.base[key] ?? null;
    const lHash = l?.hash ?? null;
    const sHash = s?.hash ?? null;
    const raw = ctx.localRaw?.get(key);
    const keepServer = ctx.keepServer(key);
    const userTouched = !keepServer && !matchesBase(l, raw, baseHash);
    const bothTouched =
      userTouched && !matchesBase(s, undefined, baseHash) && sHash !== lHash && l && s;
    // Both changed it: maybe the server only repaired fields the user did not change.
    const rebased = bothTouched
      ? withServerRepairs(l, raw, s, baseHash, ctx.repairFields)
      : undefined;

    let pick: DraftItem<T> | undefined;
    if (keepServer) {
      pick = s;
    } else if (!userTouched) {
      pick = s; // the user did not touch it
    } else if (matchesBase(s, undefined, baseHash) || sHash === lHash) {
      pick = l; // only the user changed it, or both changed it to the same thing
      if (sHash !== lHash) out.restored++;
    } else if (rebased) {
      pick = rebased; // the user's changes, with the server's repaired fields
      if (rebased.hash !== sHash) out.restored++;
    } else if (ctx.loseKeys.has(key)) {
      pick = s;
    } else {
      pick = l; // conflict: the user's version for now
      out.restored++;
      out.conflicts.push({
        key,
        label: l?.label?.trim() || s?.label?.trim() || key,
        kind: ctx.kind,
        local: l?.value,
        server: s?.value,
      });
    }
    if (pick) out.items.push(pick);
  }
  return out;
}

function isKeptKey(key: string, keepIds: ReadonlySet<string>): boolean {
  if (keepIds.size === 0) return false;
  if (key.startsWith("s:")) return keepIds.has(key.slice(2));
  if (key.startsWith("c:")) return keepIds.has(key.slice(key.lastIndexOf("/") + 1));
  return false;
}

type ShapePart = { shapes: OrnateShapeObject[]; conflicts: RestoreConflict[]; restored: number };

function mergeShapes(
  localShapes: OrnateShapeObject[],
  serverShapes: OrnateShapeObject[],
  base: Record<string, string>,
  keepIds: ReadonlySet<string>,
  loseKeys: ReadonlySet<string>
): ShapePart {
  const local = indexShapes(localShapes);
  const server = indexShapes(serverShapes);
  const ctx: MergeContext<OrnateShapeObject> = {
    base,
    keepServer: (key) => isKeptKey(key, keepIds),
    loseKeys,
    kind: "shape",
  };
  const top = mergeItems(local.items, server.items, ctx);
  const conflicts = [...top.conflicts];
  let restored = top.restored;
  const shapes: OrnateShapeObject[] = [];

  for (const item of top.items) {
    const chosen = item.value;
    if (!isDrawingWrapperShape(chosen)) {
      shapes.push(chosen);
      continue;
    }
    // Drawing wrappers compare by their own attributes; the drawings inside merge one by one, so
    // two people drawing on the same document do not conflict.
    const id = shapeId(chosen) as string;
    const lKids = local.childrenByWrapper.get(id);
    const sKids = server.childrenByWrapper.get(id);
    if (!lKids || !sKids) {
      shapes.push(chosen);
      continue;
    }
    const kids = mergeItems(lKids.items, sKids.items, { ...ctx, kind: "shape" });
    conflicts.push(...kids.conflicts);
    restored += kids.restored;
    const looseKids = lKids.loose.length ? lKids.loose : sKids.loose;
    shapes.push({ ...chosen, children: [...kids.items.map((k) => k.value), ...looseKids] });
  }

  // Wrappers the user deleted whole keep the drawings other people added since.
  for (const [key, sides] of top.sides) {
    if (sides.local || !sides.server || !isDrawingWrapperShape(sides.server.value)) continue;
    if (top.items.some((i) => i.key === key)) continue;
    const id = shapeId(sides.server.value) as string;
    const sKids = server.childrenByWrapper.get(id);
    if (!sKids || ctx.keepServer(key)) continue;
    const kids = mergeItems<OrnateShapeObject>([], sKids.items, ctx);
    conflicts.push(...kids.conflicts);
    restored += kids.restored;
    if (kids.items.length > 0) {
      shapes.push({ ...sides.server.value, children: kids.items.map((k) => k.value) });
    }
  }

  const loose = local.loose.length ? local.loose : server.loose;
  return { shapes: [...shapes, ...loose], conflicts, restored };
}

function listOf<T>(picked: Picked<T>): T[] {
  return picked.items.map((i) => i.value);
}

function recordOf<T>(picked: Picked<T>, prefix: string): Record<string, T> {
  const out: Record<string, T> = {};
  for (const item of picked.items) out[item.key.slice(prefix.length)] = item.value;
  return out;
}

/** The user's whole draft, used for a blueprint that was never saved (nothing to merge with). */
function takeDraftWhole(
  server: BlueprintDefinition,
  draft: BlueprintDefinition
): BlueprintDefinition {
  return {
    ...server,
    name: draft.name,
    description: draft.description,
    tags: draft.tags,
    aliases: draft.aliases,
    ornateShapes: draft.ornateShapes ?? [],
    timeSeriesTags: draft.timeSeriesTags ?? [],
    nonPDFFiles: draft.nonPDFFiles ?? [],
    ruleGroups: draft.ruleGroups,
    ruleBundles: draft.ruleBundles,
    shapeRuleGroups: draft.shapeRuleGroups,
    defaultStyleAttributesByOrnateShapeId: draft.defaultStyleAttributesByOrnateShapeId,
  };
}

/**
 * Re-applies the changes a dead page left behind onto the current server state. Only the user's
 * own changes (against `draft.base`) are applied; everything others did since is kept. Access
 * rights, visibility, owner and last-edited time always stay the server's.
 */
export function mergeDraftOntoServer(
  server: BlueprintDefinition,
  draft: PendingSaveDraft,
  options: MergeOptions = {}
): MergeResult {
  const loseKeys = options.loseKeys ?? new Set<string>();
  const asLoaded = (d: BlueprintDefinition) => normalizeAsLoaded(d, options.kinds).definition;

  if (draft.base && options.serverIsMissing) {
    return {
      merged: server,
      conflicts: [],
      restoredCount: 0,
      nothingToRestore: true,
      discarded: "server-missing",
    };
  }
  // Both sides as a load gives them: a repair the current load makes is no change on either side.
  const local = asLoaded(draft.definition);
  if (!draft.base) {
    const localShapes = local.ornateShapes?.length ?? 0;
    return {
      merged: takeDraftWhole(server, local),
      conflicts: [],
      restoredCount: Math.max(1, localShapes),
      nothingToRestore: false,
    };
  }

  const serverLoaded = asLoaded(server);
  const base = draft.base;
  const keepIds = new Set(draft.keepServerIds);
  const shapes = mergeShapes(
    local.ornateShapes ?? [],
    serverLoaded.ornateShapes ?? [],
    base.shapes,
    keepIds,
    loseKeys
  );

  const lf = indexFields(local);
  const lfRaw = indexFields(draft.definition);
  const sf = indexFields(serverLoaded);
  // A linked shape's rule groups come from the groups' scope, never from what was stored for it:
  // they are re-derived on the merged result, so neither side's stored list is a change.
  const derivedKeys = new Set(
    [
      ...linkedShapes(local, hasDerivedAssignments).keys(),
      ...linkedShapes(serverLoaded, hasDerivedAssignments).keys(),
    ].map((id) => `srg:${id}`)
  );
  const serverOwned = !draft.ruleGraphTrusted;
  const mergeField = <K extends keyof IndexedFields>(
    name: K,
    options: { forceServer?: boolean; repairFields?: RepairFields<unknown> } = {}
  ) => {
    if (options.forceServer) {
      const items = sf[name] as DraftItem[];
      return { items, sides: new Map(), conflicts: [], restored: 0 } as Picked<unknown>;
    }
    return mergeItems(lf[name] as DraftItem[], sf[name] as DraftItem[], {
      base: base.fields,
      keepServer: name === "shapeRuleGroups" ? (key) => derivedKeys.has(key) : () => false,
      loseKeys,
      kind: "field",
      localRaw: new Map((lfRaw[name] as DraftItem[]).map((item) => [item.key, item])),
      repairFields: options.repairFields,
    });
  };

  const ruleGroups = mergeField("ruleGroups", {
    forceServer: serverOwned,
    repairFields: RULE_GROUP_REPAIRS as RepairFields<unknown>,
  });
  const ruleBundles = mergeField("ruleBundles", {
    forceServer: serverOwned,
    repairFields: RULE_BUNDLE_REPAIRS as RepairFields<unknown>,
  });
  const shapeRuleGroups = mergeField("shapeRuleGroups", { forceServer: serverOwned });
  const timeSeriesTags = mergeField("timeSeriesTags");
  const nonPDFFiles = mergeField("nonPDFFiles");
  const styles = mergeField("styles");
  const scalars = mergeField("scalars");

  const conflicts = [
    ...shapes.conflicts,
    ...ruleGroups.conflicts,
    ...ruleBundles.conflicts,
    ...shapeRuleGroups.conflicts,
    ...timeSeriesTags.conflicts,
    ...nonPDFFiles.conflicts,
    ...styles.conflicts,
    ...scalars.conflicts,
  ];
  const restoredCount =
    shapes.restored +
    ruleGroups.restored +
    ruleBundles.restored +
    shapeRuleGroups.restored +
    timeSeriesTags.restored +
    nonPDFFiles.restored +
    styles.restored +
    scalars.restored;

  const merged: BlueprintDefinition = {
    ...serverLoaded,
    ornateShapes: shapes.shapes,
    timeSeriesTags: listOf(timeSeriesTags) as BlueprintDefinition["timeSeriesTags"],
    nonPDFFiles: listOf(nonPDFFiles) as BlueprintDefinition["nonPDFFiles"],
  };
  const keepEmpty = <T>(serverValue: T | undefined, value: T, empty: boolean): T | undefined =>
    serverValue === undefined && empty ? undefined : value;
  merged.ruleGroups = keepEmpty(
    serverLoaded.ruleGroups,
    listOf(ruleGroups) as NonNullable<BlueprintDefinition["ruleGroups"]>,
    ruleGroups.items.length === 0
  );
  merged.ruleBundles = keepEmpty(
    serverLoaded.ruleBundles,
    listOf(ruleBundles) as NonNullable<BlueprintDefinition["ruleBundles"]>,
    ruleBundles.items.length === 0
  );
  merged.shapeRuleGroups = keepEmpty(
    serverLoaded.shapeRuleGroups,
    recordOf(shapeRuleGroups, "srg:") as Record<string, string[]>,
    shapeRuleGroups.items.length === 0
  );
  merged.defaultStyleAttributesByOrnateShapeId = keepEmpty(
    serverLoaded.defaultStyleAttributesByOrnateShapeId,
    recordOf(styles, "sty:") as NonNullable<
      BlueprintDefinition["defaultStyleAttributesByOrnateShapeId"]
    >,
    styles.items.length === 0
  );
  for (const field of SCALAR_FIELDS) {
    const item = scalars.items.find((i) => i.key === `n:${field}`);
    (merged as Record<ScalarField, unknown>)[field] = item?.value;
  }
  if (typeof merged.name !== "string" || merged.name === "") merged.name = server.name;

  return {
    // Order numbers follow the merged lists; linked shapes' groups follow the merged scope.
    merged: asLoaded(merged),
    conflicts,
    restoredCount,
    nothingToRestore: restoredCount === 0 && conflicts.length === 0,
  };
}

/** Several drafts (oldest first), each merged onto the result of the previous one. */
export function mergeDraftsOntoServer(
  server: BlueprintDefinition,
  drafts: PendingSaveDraft[],
  options: MergeOptions = {}
): MergeResult {
  let current = server;
  const conflicts: RestoreConflict[] = [];
  let restoredCount = 0;
  let discarded: MergeResult["discarded"];
  for (const draft of drafts) {
    const result = mergeDraftOntoServer(current, draft, options);
    if (result.discarded) {
      discarded = result.discarded;
      continue;
    }
    current = result.merged;
    restoredCount += result.restoredCount;
    for (const c of result.conflicts) {
      if (!conflicts.some((x) => x.key === c.key)) conflicts.push(c);
    }
  }
  return {
    merged: current,
    conflicts,
    restoredCount,
    nothingToRestore: restoredCount === 0 && conflicts.length === 0,
    ...(discarded && restoredCount === 0 ? { discarded } : {}),
  };
}

/**
 * The merge again, with the server's version for every conflict the user did not choose to keep.
 * `keepKeys` are the conflict keys where the user keeps their own version.
 */
export function applyConflictChoices(
  server: BlueprintDefinition,
  drafts: PendingSaveDraft[],
  conflicts: readonly RestoreConflict[],
  keepKeys: ReadonlySet<string>,
  options: Omit<MergeOptions, "loseKeys"> = {}
): MergeResult {
  const loseKeys = new Set(conflicts.filter((c) => !keepKeys.has(c.key)).map((c) => c.key));
  return mergeDraftsOntoServer(server, drafts, { ...options, loseKeys });
}

/** True when the definitions hold the same shapes and fields (ignoring key order and volatile keys). */
export function definitionsEqual(a: BlueprintDefinition, b: BlueprintDefinition): boolean {
  const pick = (d: BlueprintDefinition) => ({
    ornateShapes: d.ornateShapes ?? [],
    timeSeriesTags: d.timeSeriesTags ?? [],
    nonPDFFiles: d.nonPDFFiles ?? [],
    ruleGroups: d.ruleGroups ?? [],
    ruleBundles: d.ruleBundles ?? [],
    shapeRuleGroups: d.shapeRuleGroups ?? {},
    styles: d.defaultStyleAttributesByOrnateShapeId ?? {},
    name: d.name,
    description: d.description ?? null,
    tags: d.tags ?? null,
    aliases: d.aliases ?? null,
  });
  return hashValue(pick(a)) === hashValue(pick(b));
}
