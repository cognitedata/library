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

  it("restores shapeRuleGroups of a shape that an undo brings back and drops them on redo", () => {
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

  it("restores and drops the box rule groups of documents an undo/redo brings back or removes", () => {
    let groups: Record<string, string[]> = { other: ["g2"] };
    const adapter = createBlueprintHistoryAdapter({
      getShapeRuleGroups: () => groups,
      updateShapeRuleGroups: (u) => {
        groups = u(groups) ?? {};
      },
    });
    const doc = { ...rec("doc-1"), className: "Group", attrs: { id: "doc-1", type: "FILE_URL" } };
    const captured = {
      "ann-1-shape-doc-1": ["g1"],
      "doc-1-ann-2-shape-doc-1": ["g3"],
      "ann-9-shape-doc-2": ["g4"],
    };
    const info = (diff: SnapshotDiff) => ({ direction: "undo" as const, label: "Delete", diff });

    adapter.applyMeta?.(captured, info(diffOf({ "doc-1": { kind: "add", after: doc } })));
    expect(groups).toEqual({
      other: ["g2"],
      "ann-1-shape-doc-1": ["g1"],
      "doc-1-ann-2-shape-doc-1": ["g3"],
    });

    adapter.applyMeta?.({}, info(diffOf({ "doc-1": { kind: "remove", before: doc } })));
    expect(groups).toEqual({ other: ["g2"] });
  });

  it("asks rule evaluation to paint shapes an undo adds", () => {
    const listener = vi.fn();
    document.addEventListener(RULE_EVAL_STAGE_HYDRATED_EVENT, listener);
    try {
      const adapter = createBlueprintHistoryAdapter({
        getShapeRuleGroups: () => ({}),
        updateShapeRuleGroups: vi.fn(),
      });
      const node = new Konva.Rect({ id: "box-1" });
      const result = { addedKeys: [], removedKeys: [], changedKeys: [], touchedNodes: [] };
      const diff = diffOf({});
      adapter.onApplied?.({ direction: "undo", label: "Move", diff, result });
      expect(listener).not.toHaveBeenCalled();

      adapter.onApplied?.({
        direction: "undo",
        label: "Delete",
        diff,
        result: { ...result, addedKeys: ["box-1"], touchedNodes: [node] },
      });
      expect(listener).toHaveBeenCalledTimes(1);
      expect((listener.mock.calls[0][0] as CustomEvent).detail).toEqual({ shapeKeys: ["box-1"] });
    } finally {
      document.removeEventListener(RULE_EVAL_STAGE_HYDRATED_EVENT, listener);
    }
  });

  it("does not touch rule groups for pure attribute changes (e.g. Move)", () => {
    const update = vi.fn();
    const adapter = createBlueprintHistoryAdapter({
      getShapeRuleGroups: () => ({}),
      updateShapeRuleGroups: update,
    });
    adapter.applyMeta?.(
      { a: [] },
      {
        direction: "undo",
        label: "Move",
        diff: diffOf({ a: { kind: "change", attrs: { x: { before: 1, after: 2 } } } }),
      }
    );
    expect(update).not.toHaveBeenCalled();
  });

  it("lets an undone annotation delete stay un-suppressed through save/load merges", () => {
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
    const staleSnapshot = [fileShape(["ann-1"])];
    const liveExport = [fileShape([])];

    // Without the guard the sticky merge resurrects the tombstone.
    expect(
      mergeSuppressedDiagramAnnotationIdsIntoExport(liveExport, staleSnapshot)[0].attrs
    ).toMatchObject({ suppressedDiagramAnnotationIds: ["ann-1"] });

    adapter.onApplied?.({
      direction: "undo",
      label: "Delete",
      diff,
      result: { addedKeys: [], removedKeys: [], changedKeys: [], touchedNodes: [] },
    });

    expect(
      mergeSuppressedDiagramAnnotationIdsIntoExport(liveExport, staleSnapshot)[0].attrs
    ).toMatchObject({ suppressedDiagramAnnotationIds: [] });
  });

  describe("link and unlink steps", () => {
    const linkChange: NodeChange = {
      kind: "change",
      attrs: { coreAssetExternalId: { before: undefined, after: "pump-1" } },
    };

    function adapterWith(initial: Record<string, string[]>) {
      const state = { groups: initial };
      const adapter = createBlueprintHistoryAdapter({
        getShapeRuleGroups: () => state.groups,
        updateShapeRuleGroups: (u) => {
          state.groups = u(state.groups) ?? {};
        },
      });
      return { adapter, state };
    }

    it("put back the rule groups of the shapes they changed", () => {
      const { adapter, state } = adapterWith({ a: ["g-sheet", "g-pump"], other: ["g2"] });
      const diff = diffOf({ a: linkChange });

      adapter.applyMeta?.({ other: ["g2"] }, { direction: "undo", label: "Link resource", diff });
      expect(state.groups).toEqual({ other: ["g2"] });

      adapter.applyMeta?.(
        { a: ["g-sheet", "g-pump"], other: ["g2"] },
        { direction: "redo", label: "Link resource", diff }
      );
      expect(state.groups).toEqual({ other: ["g2"], a: ["g-sheet", "g-pump"] });

      adapter.applyMeta?.(
        { a: ["g-sheet"] },
        { direction: "undo", label: "Unlink resource", diff }
      );
      expect(state.groups).toEqual({ other: ["g2"], a: ["g-sheet"] });
    });

    it("ask rule evaluation to paint the shapes an undo or redo relinked", () => {
      const listener = vi.fn();
      document.addEventListener(RULE_EVAL_STAGE_HYDRATED_EVENT, listener);
      try {
        const { adapter } = adapterWith({});
        const node = new Konva.Rect({ id: "box-1" });
        const result = {
          addedKeys: [],
          removedKeys: [],
          changedKeys: ["box-1"],
          touchedNodes: [node],
        };
        const diff = diffOf({ "box-1": linkChange });
        for (const label of ["Link resource", "Unlink resource"]) {
          for (const direction of ["undo", "redo"] as const) {
            adapter.onApplied?.({ direction, label, diff, result });
          }
        }
        expect(listener).toHaveBeenCalledTimes(4);
        expect((listener.mock.calls[0][0] as CustomEvent).detail).toEqual({ shapeKeys: ["box-1"] });

        listener.mockClear();
        adapter.onApplied?.({ direction: "undo", label: "Move", diff, result });
        adapter.onApplied?.({
          direction: "undo",
          label: "Link resource",
          diff,
          result: { ...result, changedKeys: [], touchedNodes: [] },
        });
        expect(listener).not.toHaveBeenCalled();
      } finally {
        document.removeEventListener(RULE_EVAL_STAGE_HYDRATED_EVENT, listener);
      }
    });

    it("are the only steps whose attribute changes carry rule groups", () => {
      const { adapter, state } = adapterWith({ a: ["g-toggled"] });
      adapter.applyMeta?.(
        {},
        { direction: "undo", label: "Change style", diff: diffOf({ a: linkChange }) }
      );
      expect(state.groups).toEqual({ a: ["g-toggled"] });
    });

    it("record the rule groups of the change, not the ones React has not rendered yet", () => {
      const { adapter } = adapterWith({ stale: ["g1"] });
      let captured: unknown;
      recordWithShapeRuleGroups({ fresh: ["g2"] }, () => {
        captured = adapter.captureMeta?.();
      });
      expect(captured).toEqual({ fresh: ["g2"] });
      expect(adapter.captureMeta?.()).toEqual({ stale: ["g1"] });
    });

    it("stop recording the override when recording throws", () => {
      const { adapter } = adapterWith({ stale: ["g1"] });
      expect(() =>
        recordWithShapeRuleGroups({ fresh: ["g2"] }, () => {
          throw new Error("save failed");
        })
      ).toThrow("save failed");
      expect(adapter.captureMeta?.()).toEqual({ stale: ["g1"] });
    });

    it("put the linked look back on, or take it off, for the shapes undo/redo touched", () => {
      const { adapter } = adapterWith({});
      const node = new Konva.Rect({
        id: "drawn-1",
        type: "RECT",
        name: "drawing",
        userGenerated: true,
        stroke: "black",
        coreAssetExternalId: "pump-1",
      });
      const result = {
        addedKeys: [],
        removedKeys: [],
        changedKeys: ["drawn-1"],
        touchedNodes: [node],
      };

      adapter.onApplied?.({ direction: "redo", label: "Link resource", diff: diffOf({}), result });
      expect(lookNameOf(node)).toBe("asset");

      node.setAttr("coreAssetExternalId", undefined);
      adapter.onApplied?.({ direction: "undo", label: "Link resource", diff: diffOf({}), result });
      expect(lookNameOf(node)).toBeUndefined();
      expect(node.stroke()).toBe("black");
    });
  });
});
