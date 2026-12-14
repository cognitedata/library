import { findKonvaNodeById } from "@/Blueprint/utils/rule-shape-keys";
import type Konva from "konva";
import isEqual from "lodash/isEqual";

import { linkOf } from "./annotation-apply";
import type { LinkChange, ShapeRuleGroups } from "./types";

/** Rule groups to set per shape key; undefined removes the entry. */
export type RuleGroupReplacements = ReadonlyMap<string, string[] | undefined>;

type LinkedRuleGroups = LinkChange & {
  groupsBefore: string[] | undefined;
  groupsAfter: string[] | undefined;
};

const sameIds = (a: readonly string[] | undefined, b: readonly string[] | undefined) =>
  isEqual(a ?? [], b ?? []);

export type LinkedRuleGroupTracker = {
  /** Remembers the rule groups of shapes an apply re-linked, on both sides of its undo step. */
  record: (
    changes: readonly LinkChange[],
    groupsBefore: ShapeRuleGroups,
    groupsAfter: ShapeRuleGroups
  ) => void;
  /**
   * After an undo or redo: the shapes that now carry the other side's link get that side's rule
   * groups back. Shapes whose groups were edited since are left alone.
   */
  reconcile: (stage: Konva.Stage, groups: ShapeRuleGroups) => RuleGroupReplacements;
  readonly size: number;
};

/**
 * Undo and redo restore the rule groups of shapes they add or remove, but not of shapes they only
 * change (`createBlueprintHistoryAdapter`). A box whose asset an update changed got the groups of
 * its new asset, so this tracks which groups go with which link.
 */
export function createLinkedRuleGroupTracker(): LinkedRuleGroupTracker {
  const records = new Map<string, LinkedRuleGroups>();
  return {
    record(changes, groupsBefore, groupsAfter) {
      for (const change of changes) {
        const before = groupsBefore[change.shapeKey];
        const after = groupsAfter[change.shapeKey];
        if (sameIds(before, after)) continue;
        records.set(change.shapeKey, { ...change, groupsBefore: before, groupsAfter: after });
      }
    },
    reconcile(stage, groups) {
      const replacements = new Map<string, string[] | undefined>();
      for (const record of records.values()) {
        const node = findKonvaNodeById(stage, record.shapeKey);
        if (!node) continue;
        const link = linkOf(node, record.linkAttr);
        const current = groups[record.shapeKey];
        if (link === record.before && sameIds(current, record.groupsAfter)) {
          replacements.set(record.shapeKey, record.groupsBefore);
        } else if (link === record.after && sameIds(current, record.groupsBefore)) {
          replacements.set(record.shapeKey, record.groupsAfter);
        }
      }
      return replacements;
    },
    get size() {
      return records.size;
    },
  };
}

export function withRuleGroups(
  groups: ShapeRuleGroups | undefined,
  replacements: RuleGroupReplacements
): ShapeRuleGroups {
  const next = { ...(groups ?? {}) };
  for (const [key, ids] of replacements) {
    if (ids?.length) next[key] = [...ids];
    else delete next[key];
  }
  return next;
}
