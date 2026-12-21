import { RULE_EVAL_STAGE_HYDRATED_EVENT } from "@/Blueprint/Blueprint/useRuleGroupEvaluation.lib";
import type { OrnateShapeObject } from "@/ornate";
import type { NodeChange, SnapshotDiff } from "@/ornate/history/snapshot-diff";
import { lookNameOf } from "@/ornate/utils/shape-look";
import Konva from "konva";
import { afterEach, describe, expect, it, vi } from "vitest";
import {
  mergeSuppressedDiagramAnnotationIdsIntoExport,
  resetDiagramAnnotationUnsuppressGuard,
} from "./annotation-canvas";
import { createBlueprintHistoryAdapter, recordWithShapeRuleGroups } from "./canvas-history-adapter";

const diffOf = (entries: Record<string, NodeChange>): SnapshotDiff => ({
  nodes: new Map(Object.entries(entries)),
  order: new Map(),
});
const rec = (key: string) => ({ key, parentKey: "layer:main", className: "Rect", attrs: {} });
const fileShape = (suppressed: string[]): OrnateShapeObject =>
  ({
    className: "Group",
    children: [],
    attrs: { id: "file-1", type: "FILE_URL", suppressedDiagramAnnotationIds: suppressed },
  }) as unknown as OrnateShapeObject;

describe("createBlueprintHistoryAdapter", () => {
  afterEach(() => resetDiagramAnnotationUnsuppressGuard());

  it("restores and drops shapeRuleGroups on undo/redo for shapes and documents", () => {
    let groups: Record<string, string[]> = { other: ["g2"] };
    const adapter = createBlueprintHistoryAdapter({
      getShapeRuleGroups: () => groups,
      updateShapeRuleGroups: (u) => {
        groups = u(groups) ?? {};
      },
    });
    const info = (diff: SnapshotDiff) => ({ direction: "undo" as const, label: "Delete", diff });

    adapter.applyMeta?.({ a: ["g1"] }, info(diffOf({ a: { kind: "add", after: rec("a") } })));
    expect(groups).toEqual({ other: ["g2"], a: ["g1"] });

    adapter.applyMeta?.({}, info(diffOf({ a: { kind: "remove", before: rec("a") } })));
    expect(groups).toEqual({ other: ["g2"] });
  });

  it("keeps undone annotation deletes un-suppressed through save/load merges", () => {
    const adapter = createBlueprintHistoryAdapter({
      getShapeRuleGroups: () => ({}),
      updateShapeRuleGroups: vi.fn(),
    });
    const diff = diffOf({
      "file-1": {
        kind: "change",
        attrs: { suppressedDiagramAnnotationIds: { before: ["ann-1"], after: [] } },
      },
    });
    adapter.onApplied?.({
      direction: "undo",
      label: "Delete",
      diff,
      result: { addedKeys: [], removedKeys: [], changedKeys: [], touchedNodes: [] },
    });
    expect(
      mergeSuppressedDiagramAnnotationIdsIntoExport([fileShape([])], [fileShape(["ann-1"])])[0]
        .attrs
    ).toMatchObject({ suppressedDiagramAnnotationIds: [] });
  });

  it("handles link/unlink steps: rule groups, repaint event, override recording, and linked look", () => {
    const listener = vi.fn();
    document.addEventListener(RULE_EVAL_STAGE_HYDRATED_EVENT, listener);
    try {
      let groups: Record<string, string[]> = { a: ["g-sheet", "g-pump"], other: ["g2"] };
      const adapter = createBlueprintHistoryAdapter({
        getShapeRuleGroups: () => groups,
        updateShapeRuleGroups: (u) => {
          groups = u(groups) ?? {};
        },
      });
      const linkChange: NodeChange = {
        kind: "change",
        attrs: { coreAssetExternalId: { before: undefined, after: "pump-1" } },
      };
      adapter.applyMeta?.(
        { other: ["g2"] },
        { direction: "undo", label: "Link resource", diff: diffOf({ a: linkChange }) }
      );
      expect(groups).toEqual({ other: ["g2"] });

      let captured: unknown;
      recordWithShapeRuleGroups({ fresh: ["g2"] }, () => {
        captured = adapter.captureMeta?.();
      });
      expect(captured).toEqual({ fresh: ["g2"] });

      const node = new Konva.Rect({
        id: "drawn-1",
        type: "RECT",
        name: "drawing",
        userGenerated: true,
        stroke: "black",
        coreAssetExternalId: "pump-1",
      });
      adapter.onApplied?.({
        direction: "redo",
        label: "Link resource",
        diff: diffOf({ "drawn-1": linkChange }),
        result: { addedKeys: [], removedKeys: [], changedKeys: ["drawn-1"], touchedNodes: [node] },
      });
      expect(lookNameOf(node)).toBe("asset");
      expect(listener).toHaveBeenCalledTimes(1);
    } finally {
      document.removeEventListener(RULE_EVAL_STAGE_HYDRATED_EVENT, listener);
    }
  });
});
