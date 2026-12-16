import {
  dispatchRuleEvalStageHydrated,
  startUndoRulesPaintSpan,
} from "@/Blueprint/Blueprint/useRuleGroupEvaluation.lib";
import type { HistoryAdapter } from "@/ornate/history/canvas-history";
import { HISTORY_LABELS } from "@/ornate/history/labels";
import type { NodeRec } from "@/ornate/history/snapshot-diff";

import {
  isAnnotationKeyOfDocuments,
  isDiagramAnnotationShape,
  noteDiagramAnnotationsUnsuppressed,
  syncLinkedShapeLooks,
} from "./annotation-canvas";
import { konvaNodeRuleKey } from "./rule-shape-keys";

type ShapeRuleGroups = Record<string, string[]>;

type Options = {
  getShapeRuleGroups: () => ShapeRuleGroups | undefined;
  updateShapeRuleGroups: (
    updater: (prev: ShapeRuleGroups | undefined) => ShapeRuleGroups | undefined
  ) => void;
};

const asIdList = (v: unknown): string[] => (Array.isArray(v) ? v.map(String) : []);

const documentIdOf = (key: string, rec: NodeRec): string | undefined =>
  rec.attrs.type === "FILE_URL" ? String(rec.attrs.id ?? key) : undefined;

/** Steps that change the rule groups of the shapes they change: (un)linking a shape. */
const LINK_STEP_LABELS: ReadonlySet<string> = new Set([
  HISTORY_LABELS.linkResource,
  HISTORY_LABELS.unlinkResource,
]);

/** Set only while `recordWithShapeRuleGroups` records a step (see there). */
let recordingShapeRuleGroups: ShapeRuleGroups | undefined;

/**
 * Record an undo step whose `shapeRuleGroups` changed in the same action. The rule groups the
 * adapter reads come from React state, which only has the new ones after the next render; the
 * step must hold them now so redo can put them back.
 */
export function recordWithShapeRuleGroups(
  shapeRuleGroups: ShapeRuleGroups,
  record: () => void
): void {
  recordingShapeRuleGroups = shapeRuleGroups;
  try {
    record();
  } finally {
    recordingShapeRuleGroups = undefined;
  }
}

/**
 * Connects canvas undo/redo to Blueprint state that lives outside the Konva tree:
 * - `shapeRuleGroups` entries of shapes that are removed/restored by an undo step, including the
 *   annotation boxes of restored/removed documents (they are never in the diff themselves), and
 *   of shapes a link / unlink step changed.
 * - Sticky annotation tombstones: ids that an undo removes from a FILE_URL are guarded so the
 *   save/load merge helpers do not resurrect them from an older snapshot.
 * - The linked look of drawings whose link came back or went away (looks are never saved).
 */
export function createBlueprintHistoryAdapter(options: Options): HistoryAdapter {
  return {
    isHydratedChild: isDiagramAnnotationShape,

    captureMeta: () => ({ ...(recordingShapeRuleGroups ?? options.getShapeRuleGroups() ?? {}) }),

    applyMeta: (meta, info) => {
      const target = (meta ?? {}) as ShapeRuleGroups;
      // `info.diff` is the diff being applied: "add" = shape comes back, "remove" = shape goes.
      const restore: string[] = [];
      const drop: string[] = [];
      const relinked: string[] = [];
      const restoredDocs = new Set<string>();
      const removedDocs = new Set<string>();
      const isLinkStep = LINK_STEP_LABELS.has(info.label);
      for (const [key, change] of info.diff.nodes) {
        if (change.kind === "add") {
          if (target[key]?.length) restore.push(key);
          const docId = documentIdOf(key, change.after);
          if (docId) restoredDocs.add(docId);
        }
        if (change.kind === "remove") {
          drop.push(key);
          const docId = documentIdOf(key, change.before);
          if (docId) removedDocs.add(docId);
        }
        if (change.kind === "change" && isLinkStep) relinked.push(key);
      }
      for (const key of Object.keys(target)) {
        if (target[key]?.length && isAnnotationKeyOfDocuments(key, restoredDocs)) restore.push(key);
      }
      if (restore.length === 0 && drop.length === 0 && relinked.length === 0) return;
      options.updateShapeRuleGroups((prev) => {
        const next = { ...(prev ?? {}) };
        for (const key of restore) next[key] = [...target[key]];
        for (const key of drop) delete next[key];
        for (const key of relinked) {
          if (target[key]?.length) next[key] = [...target[key]];
          else delete next[key];
        }
        if (removedDocs.size > 0) {
          for (const key of Object.keys(next)) {
            if (isAnnotationKeyOfDocuments(key, removedDocs)) delete next[key];
          }
        }
        return next;
      });
    },

    onApplied: ({ diff, label, result }) => {
      const unsuppressed: { parentFileId: string; annotationId: string }[] = [];
      for (const [key, change] of diff.nodes) {
        if (change.kind !== "change") continue;
        const attr = change.attrs.suppressedDiagramAnnotationIds;
        if (!attr) continue;
        const after = new Set(asIdList(attr.after));
        for (const id of asIdList(attr.before)) {
          if (!after.has(id)) unsuppressed.push({ parentFileId: key, annotationId: id });
        }
      }
      if (unsuppressed.length > 0) {
        noteDiagramAnnotationsUnsuppressed(unsuppressed);
      }
      // The layers were just scheduled to redraw; looks put on now are in that frame.
      syncLinkedShapeLooks(result.touchedNodes);
      // Restored shapes are new nodes: have rule evaluation paint them right away.
      if (result.addedKeys.length > 0) {
        const restoredKeys = result.touchedNodes.map((node) => konvaNodeRuleKey(node));
        startUndoRulesPaintSpan(restoredKeys);
        dispatchRuleEvalStageHydrated(restoredKeys);
      } else if (LINK_STEP_LABELS.has(label) && result.changedKeys.length > 0) {
        // A link came back or went away: paint (or un-paint) the shapes it changed.
        dispatchRuleEvalStageHydrated(result.touchedNodes.map((node) => konvaNodeRuleKey(node)));
      }
    },
  };
}
