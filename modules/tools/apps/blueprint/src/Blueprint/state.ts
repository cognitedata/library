import type { BlueprintDefinition, PropertyBinding } from "@/Blueprint/typings/index";
import {
  mergePendingRuleGraphOntoBlueprint,
  pendingRuleGraphMatchesBlueprint,
} from "@/Blueprint/utils/blueprint-load-utils";
import { addShapeRuleGroupIds } from "@/Blueprint/utils/getBulkRuleGroupIds";
import { withToggleFlagsFrom } from "@/Blueprint/utils/rule-toggle-utils";
import type { OrnateFileAnnotation } from "@/ornate";
import { DefaultValue, atom, selector } from "recoil";

/**
 * Where a pinned card sits relative to its shape: a corner of the shape's rectangle (0/1 along each
 * axis) plus the offset from that corner to the card's top-left, in stage pixels.
 */
export interface CardAttachment {
  anchor: { x: 0 | 1; y: 0 | 1 };
  offset: { x: number; y: number };
}

export interface PinnedAssetCard {
  id: string;
  assetExternalId: string;
  /** Instance space from shape `coreAssetSpace` (annotation); drives instances.retrieve space. */
  assetSpace?: string;
  assetName: string;
  shapeId: string;
  position: { x: number; y: number };
  /** Missing on cards built before attachments existed: derived from `position` on first follow. */
  attachment?: CardAttachment;
}

export type CardPin = Pick<PinnedAssetCard, "id" | "position">;

export interface PinnedTimeSeriesCard {
  id: string;
  shapeId: string;
  timeSeriesExternalId: string;
  timeSeriesSpace?: string;
  timeSeriesName: string;
  position: { x: number; y: number };
  attachment?: CardAttachment;
  /** Stage-space center of the linked TS shape (for connector line). */
  linkAnchor?: { x: number; y: number };
}

export const activeBlueprintAtom = atom<BlueprintDefinition | undefined>({
  key: "activeBlueprint",
  default: undefined,
});

/**
 * The open blueprint's rule groups and bundles alone: a subscriber re-renders when those change,
 * not on every other edit of the blueprint (a shape moved, a rename).
 */
export const activeRuleGroupsSelector = selector({
  key: "activeRuleGroups",
  get: ({ get }) => get(activeBlueprintAtom)?.ruleGroups,
});

export const activeRuleBundlesSelector = selector({
  key: "activeRuleBundles",
  get: ({ get }) => get(activeBlueprintAtom)?.ruleBundles,
});

export const activeBlueprintAnnotationLabelsAtom = atom<OrnateFileAnnotation[]>({
  key: "activeBlueprintAnnotationLabels",
  default: [],
});

/** The relation card: a relation rule's linked instances for one asset. */
export interface FloatingRelationCard {
  assetSpace?: string;
  assetExternalId?: string;
  assetName?: string;
  relationView?: PropertyBinding["relationView"];
  relationLinkProperty?: string;
  displayColumns?: string[];
  ruleGroupName?: string;
  /** The canvas selection when it opened: it closes once the selection changes. */
  selectionKey: string;
}

/**
 * The one floating card on the canvas: the selected shape's asset or time series card, or a
 * relation card. Opening one replaces the other. Cards close on a selection change, Escape, and
 * when the page or blueprint changes (the blueprint view resets this on unmount).
 */
export type FloatingCard =
  | { kind: "asset"; card: PinnedAssetCard }
  | { kind: "timeseries"; card: PinnedTimeSeriesCard }
  | { kind: "relation"; card: FloatingRelationCard };

export type PinnedShapeCard = Extract<FloatingCard, { kind: "asset" | "timeseries" }>;

export const floatingCardAtom = atom<FloatingCard | null>({
  key: "floatingCard",
  default: null,
});

const NO_ASSET_CARDS: PinnedAssetCard[] = [];
const NO_TIME_SERIES_CARDS: PinnedTimeSeriesCard[] = [];

/**
 * The asset card as a list (empty or one), a view of `floatingCardAtom`. Setting a card replaces
 * whatever floats; setting an empty list closes only an asset card.
 */
export const pinnedAssetCardsAtom = selector<PinnedAssetCard[]>({
  key: "pinnedAssetCards",
  get: ({ get }) => {
    const floating = get(floatingCardAtom);
    return floating?.kind === "asset" ? [floating.card] : NO_ASSET_CARDS;
  },
  set: ({ get, set }, value) => {
    const floating = get(floatingCardAtom);
    const next = value instanceof DefaultValue ? undefined : value[value.length - 1];
    if (!next) {
      if (floating?.kind === "asset") set(floatingCardAtom, null);
      return;
    }
    if (floating?.kind === "asset" && floating.card === next) return;
    set(floatingCardAtom, { kind: "asset", card: next });
  },
});

/** The time series card as a list (empty or one), a view of `floatingCardAtom` like the asset card. */
export const pinnedTimeSeriesCardsAtom = selector<PinnedTimeSeriesCard[]>({
  key: "pinnedTimeSeriesCards",
  get: ({ get }) => {
    const floating = get(floatingCardAtom);
    return floating?.kind === "timeseries" ? [floating.card] : NO_TIME_SERIES_CARDS;
  },
  set: ({ get, set }, value) => {
    const floating = get(floatingCardAtom);
    const next = value instanceof DefaultValue ? undefined : value[value.length - 1];
    if (!next) {
      if (floating?.kind === "timeseries") set(floatingCardAtom, null);
      return;
    }
    if (floating?.kind === "timeseries" && floating.card === next) return;
    set(floatingCardAtom, { kind: "timeseries", card: next });
  },
});

export const pendingBlueprintOpsAtom = atom<{ deleting: string[]; duplicating: string[] }>({
  key: "pendingBlueprintOps",
  default: { deleting: [], duplicating: [] },
});

/**
 * Incremented while a global rule group/bundle import is in flight (DMS writes before Recoil persist).
 * BlueprintPage `onSave` skips when positive to avoid autosave undoing in-progress imports.
 */
export const ruleLibraryImportLockAtom = atom({
  key: "ruleLibraryImportLock",
  default: 0,
});

/** True while an explicit user save (rule edit/create, rename, bundle create) is in flight — not rule toggles or background autosave. */
export const explicitSaveInProgressAtom = atom<boolean>({
  key: "explicitSaveInProgressAtom",
  default: false,
});

/**
 * How long after a rule or bundle toggle its evaluation, paint and sidebar publish are still in
 * flight: redundant fetch passes are held back for it, and the toggle stays the newest change.
 */
export const TOGGLE_FETCH_SUPPRESS_MS = 10_000;

let toggleOnlyStampedAt: number | null = null;

/**
 * True while the newest rule-state change is a toggle (on/off flags only, no structural change)
 * and its evaluation window (`TOGGLE_FETCH_SUPPRESS_MS`) lasts. Set by the drawer's toggle handler;
 * ends by itself, and at once on `persist` and BlueprintPage's saveBlueprintMutation.onSuccess.
 * Evaluation, paint, the sidebar and comment polling read it to keep a toggle pass light; a toggle
 * that never ended would keep every later pass light. It has no say in dirty tracking or saving:
 * on/off is view state and is never saved (see `isToggleOnlyChange`).
 */
export const pendingToggleOnlyRef = {
  get current(): boolean {
    return (
      toggleOnlyStampedAt !== null && Date.now() - toggleOnlyStampedAt < TOGGLE_FETCH_SUPPRESS_MS
    );
  },
  set current(isToggle: boolean) {
    toggleOnlyStampedAt = isToggle ? Date.now() : null;
  },
};

/**
 * Skip `setLatestRuleEvaluation` for the next N eval publishes after structural `persist()`.
 * Create with AI can trigger 2+ fetch/eval passes (query key bumps + Recoil sync).
 */
export const skipSidebarPublishCountRef = { current: 0 };

/**
 * True while RuleGroupsDrawer is waiting to flush a structural DMS save (Create with AI, import).
 * BlueprintPage autosave must not run — it would overwrite the drawer save with stale Recoil.
 */
export const drawerStructuralSavePendingRef = { current: false };

/**
 * Invoked when RuleGroupsDrawer `flushDebouncedSave` succeeds.
 * BlueprintPage registers a handler to clear `isDirtyRef` when the saved snapshot is still the active
 * blueprint object (reference equality — canvas edits spread into a new object).
 */
export const onDrawerStructuralSaveSuccessRef = {
  current: null as ((saved: BlueprintDefinition) => void) | null,
};

/**
 * Fresh structural-save variables (Create with AI, import) for the next post-save server snapshot merge.
 * Recoil can lag behind `mutate(variables)` — use this as `liveBlueprint` in applyDefaultEnable so
 * newly created groups stay enabled instead of inheriting stale `enabled: false` from Recoil.
 */
export const structuralSaveEnableMergeRef = {
  current: null as BlueprintDefinition | null,
};

/**
 * Rule-graph snapshot of the drawer's latest STRUCTURAL change (create, edit, import, bundle
 * membership) while Recoil's activeBlueprintAtom is still catching up with it. Recoil is the one
 * source of the on/off flags (a toggle updates it at once); a toggle made while a snapshot is
 * waiting is mirrored onto it by `mirrorToggledGraphOntoPending`, so reading either gives the same
 * answer. Eval and BlueprintPage's save/enable-merge use it for the structure Recoil lacks.
 * The drawer releases it (sets it to null) once its structural save is done and Recoil holds the
 * structure: a snapshot that outlives that would answer for a Recoil that has moved on.
 */
export const pendingRuleGraphSnapshotRef = {
  current: null as BlueprintDefinition | null,
};

/**
 * A switch was just flipped in Recoil. A structural snapshot that is still waiting for Recoil
 * follows the flags (and the shape assignments the toggle added), so a later read of the snapshot
 * cannot bring an older switch back. Its structure is left alone: it knows changes Recoil lacks.
 */
export function mirrorToggledGraphOntoPending(
  toggled: BlueprintDefinition,
  assigned?: Record<string, string[]>
): void {
  const pending = pendingRuleGraphSnapshotRef.current;
  if (!pending || !pendingRuleGraphMatchesBlueprint(pending, toggled)) return;
  let shapeRuleGroups = pending.shapeRuleGroups;
  for (const [shapeKey, ids] of Object.entries(assigned ?? {})) {
    shapeRuleGroups = addShapeRuleGroupIds(shapeRuleGroups ?? {}, shapeKey, ids);
  }
  pendingRuleGraphSnapshotRef.current = {
    ...pending,
    ruleGroups: withToggleFlagsFrom(pending.ruleGroups, toggled.ruleGroups),
    ruleBundles: withToggleFlagsFrom(pending.ruleBundles, toggled.ruleBundles),
    ...(shapeRuleGroups !== pending.shapeRuleGroups ? { shapeRuleGroups } : {}),
  };
}

/** Drop drawer toggle/eval snapshots when navigating to another blueprint. */
export function clearPendingRuleGraphRefsOnBlueprintSwitch(): void {
  pendingRuleGraphSnapshotRef.current = null;
  pendingToggleOnlyRef.current = false;
}

/** Pending drawer snapshot only when it belongs to the active blueprint (not a prior navigation). */
export function resolvePendingRuleGraphForBlueprint(
  recoilBlueprint: BlueprintDefinition | null | undefined,
  blueprintKey?: string
): BlueprintDefinition | null {
  const pending = pendingRuleGraphSnapshotRef.current;
  if (!pending || !recoilBlueprint) return null;
  return pendingRuleGraphMatchesBlueprint(pending, recoilBlueprint, blueprintKey) ? pending : null;
}

/** Rule graph for UI/eval: the structural snapshot still waiting for Recoil when same blueprint, else Recoil. */
export function resolveRuleGraphBlueprint(
  recoilBlueprint: BlueprintDefinition | null | undefined,
  blueprintKey?: string
): BlueprintDefinition | undefined {
  return (
    resolvePendingRuleGraphForBlueprint(recoilBlueprint, blueprintKey) ??
    recoilBlueprint ??
    undefined
  );
}

/** The blueprint a save, a local draft or a post-save merge starts from: Recoil's, plus the structure still waiting for it. */
export function withPendingRuleGraphForSave(
  base: BlueprintDefinition,
  blueprintKey?: string
): BlueprintDefinition {
  return mergePendingRuleGraphOntoBlueprint(
    base,
    pendingRuleGraphSnapshotRef.current,
    blueprintKey
  );
}

/** A delete waiting for the user to accept that locked items go with it. */
export type PendingLockedDelete = {
  lockedCount: number;
  sheetCount: number;
  /** Selected sheets that are locked. */
  lockedSheetCount?: number;
  confirm: () => void;
};

export const pendingLockedDeleteAtom = atom<PendingLockedDelete | null>({
  key: "pendingLockedDelete",
  default: null,
  // Holds a callback; Recoil must not freeze or clone it.
  dangerouslyAllowMutability: true,
});
