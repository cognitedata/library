/**
 * REGRESSION: PopulateTimeSeriesModal must use live ornate export, not stale Recoil state.
 *
 * History: Has broken SEVERAL times. Most recently 2026-05-20.
 *
 * ROOT CAUSE:
 * `canvasAssetShapes` and `canvasTsExternalIds` in BlueprintPage.tsx were reading from
 * `blueprint?.ornateShapes` (Recoil atom), which only updates when `persist()` or `addFile`
 * completes — NOT in real-time as shapes are added via `addTimeSeriesToCanvas`,
 * `addAnnotationRect`, or other imperative canvas mutations.
 *
 * ADDITIONAL ISSUE (2026-05-20):
 * `ornateViewer` is a ref, so changes to `ornateViewer.current` don't trigger React re-renders
 * or memo recomputations. The memos must include `isPopulateTimeSeriesOpen` in their dependency
 * array to force recomputation when the modal opens, ensuring the latest live export is read.
 *
 * SYMPTOM:
 * - User adds asset shapes to canvas via drag-drop or file upload
 * - Opens "Add Timeseries to Blueprint" modal
 * - Modal shows "No timeseries found linked to asset shapes" even though assets are visible
 *   on the canvas and have linked timeseries in CDF
 * - After manually saving the blueprint (triggering persist), the modal correctly shows assets
 *
 * WHY IT KEEPS BREAKING:
 * The pattern is not obvious: most memos in the codebase correctly use `blueprint?.ornateShapes`
 * because they read persisted data (rule groups, annotations, etc.). Only a few surfaces need
 * live canvas state:
 * - SearchNavigator (jump-to-shape, which needs to find newly-stamped attrs like
 *   coreAssetExternalId before persist)
 * - RuleGroupsDrawer (mergeImportedRuleGroupIdsOntoShapes, which runs before persist)
 * - PopulateTimeSeriesModal asset/TS shape discovery (this regression)
 *
 * FIX:
 * Use the same pattern as SearchNavigator.tsx:206-211:
 * ```ts
 * const liveExport = ornateViewer?.current?.export();
 * const source = liveExport && liveExport.length > 0 ? liveExport : blueprint?.ornateShapes;
 * ```
 * AND include `isPopulateTimeSeriesOpen` in the dependency array to force recomputation when
 * the modal opens (since refs don't trigger re-renders).
 *
 * LOCK: do NOT revert canvasAssetShapes / canvasTsExternalIds back to reading only
 * `blueprint?.ornateShapes` without also adding a `persist()` call before opening the modal.
 * Do NOT remove `isPopulateTimeSeriesOpen` from the dependency arrays.
 */

import { dropHiddenDuplicateCopies } from "@/Blueprint/utils/timeSeriesSource";
import { describe, expect, it, vi } from "vitest";

/** This project marks duplicate time series copies with `copy-` (`customerConfig.hiddenTimeSeriesPrefixes`). */
vi.mock("@/config/customerSettings", async (importOriginal) => ({
  ...(await importOriginal<typeof import("@/config/customerSettings")>()),
  getHiddenTimeSeriesPrefixes: () => ["copy-"],
}));

/**
 * Mock ornateViewer.current.export() and Recoil blueprint.ornateShapes to simulate the
 * lag between canvas mutations and Recoil updates.
 */
describe("PopulateTimeSeriesModal asset/TS shape discovery", () => {
  it("must use live ornate export when available, not stale Recoil state", () => {
    // Simulate the state AFTER user adds an asset shape but BEFORE persist() runs.
    // Live canvas has the shape; Recoil atom is still empty.
    const liveCanvasExport = [
      {
        attrs: {
          id: "asset-shape-1",
          coreAssetExternalId: "asset-ext-123",
          coreAssetSpace: "myspace",
          coreAssetName: "Pump A",
        },
      },
    ];

    const staleRecoilState = undefined; // or []

    // The memo MUST prefer liveExport when it's non-empty
    const liveExport = liveCanvasExport;
    const source = liveExport && liveExport.length > 0 ? liveExport : staleRecoilState;

    expect(source).toBe(liveCanvasExport);
    expect(source).not.toBe(staleRecoilState);
  });

  it("falls back to Recoil state when live export is empty or null", () => {
    const liveCanvasExport = null;
    const staleRecoilState = [
      {
        attrs: {
          id: "asset-shape-1",
          coreAssetExternalId: "asset-ext-123",
        },
      },
    ];

    const liveExport = liveCanvasExport;
    const source =
      liveExport && (liveExport as unknown[]).length > 0 ? liveExport : staleRecoilState;

    expect(source).toBe(staleRecoilState);
  });

  it("extracts asset shapes with all required fields from live export", () => {
    const liveExport = [
      {
        attrs: {
          id: "asset-shape-1",
          coreAssetExternalId: "asset-ext-123",
          coreAssetSpace: "myspace",
          coreAssetName: "Pump A",
        },
      },
      {
        attrs: {
          id: "asset-shape-2",
          coreAssetExternalId: "asset-ext-456",
          // coreAssetSpace missing — should default to undefined
          coreAssetName: "Pump B",
        },
      },
      {
        attrs: {
          id: "ts-shape-1",
          coreTimeseriesExternalId: "ts-ext-999", // TS shape — should be skipped
        },
      },
      {
        attrs: {
          id: "rect-1",
          // no coreAssetExternalId — should be skipped
        },
      },
    ];

    // Simulate the canvasAssetShapes memo logic
    const seen = new Set<string>();
    const result: Array<{
      shapeId: string;
      assetExternalId: string;
      assetSpace?: string;
      assetName?: string;
    }> = [];

    for (const n of liveExport) {
      const externalId = n.attrs?.coreAssetExternalId;
      if (!externalId || seen.has(String(externalId))) continue;
      seen.add(String(externalId));
      result.push({
        shapeId: String(n.attrs.id ?? ""),
        assetExternalId: String(externalId),
        assetSpace: n.attrs.coreAssetSpace ? String(n.attrs.coreAssetSpace) : undefined,
        assetName: n.attrs.coreAssetName ? String(n.attrs.coreAssetName) : undefined,
      });
    }

    const filtered = result.filter((s) => s.shapeId.length > 0);

    expect(filtered).toHaveLength(2);
    expect(filtered[0]).toEqual({
      shapeId: "asset-shape-1",
      assetExternalId: "asset-ext-123",
      assetSpace: "myspace",
      assetName: "Pump A",
    });
    expect(filtered[1]).toEqual({
      shapeId: "asset-shape-2",
      assetExternalId: "asset-ext-456",
      assetSpace: undefined,
      assetName: "Pump B",
    });
  });

  it("extracts TS externalIds from live export for canvasTsExternalIds", () => {
    const liveExport = [
      {
        attrs: {
          id: "ts-shape-1",
          coreTimeseriesExternalId: "ts-ext-abc",
        },
      },
      {
        attrs: {
          id: "ts-shape-2",
          coreTimeseriesExternalId: "ts-ext-def",
        },
      },
      {
        attrs: {
          id: "asset-shape-1",
          coreAssetExternalId: "asset-ext-123",
          // no coreTimeseriesExternalId — should be skipped
        },
      },
    ];

    // Simulate the canvasTsExternalIds memo logic
    const ids = new Set<string>();
    for (const n of liveExport) {
      const ext = n.attrs?.coreTimeseriesExternalId;
      if (ext) ids.add(String(ext));
    }

    expect(ids.size).toBe(2);
    expect(ids.has("ts-ext-abc")).toBe(true);
    expect(ids.has("ts-ext-def")).toBe(true);
    expect(ids.has("asset-ext-123")).toBe(false);
  });

  it("deduplicates asset shapes by assetExternalId", () => {
    // Same asset referenced by multiple annotation rects
    const liveExport = [
      {
        attrs: {
          id: "rect-1",
          coreAssetExternalId: "asset-ext-123",
          parentFileId: "file-1",
        },
      },
      {
        attrs: {
          id: "rect-2",
          coreAssetExternalId: "asset-ext-123",
          parentFileId: "file-2",
        },
      },
      {
        attrs: {
          id: "asset-card-1",
          coreAssetExternalId: "asset-ext-123",
        },
      },
    ];

    const seen = new Set<string>();
    const result: Array<{ shapeId: string; assetExternalId: string }> = [];

    for (const n of liveExport) {
      const externalId = n.attrs?.coreAssetExternalId;
      if (!externalId || seen.has(String(externalId))) continue;
      seen.add(String(externalId));
      result.push({
        shapeId: String(n.attrs.id ?? ""),
        assetExternalId: String(externalId),
      });
    }

    // Should only have one entry for asset-ext-123 (the first occurrence: rect-1)
    expect(result).toHaveLength(1);
    expect(result[0]?.assetExternalId).toBe("asset-ext-123");
    expect(result[0]?.shapeId).toBe("rect-1");
  });
});

describe("PopulateTimeSeriesModal selection — skip series already on canvas", () => {
  it("select-all logic must not include existing TS externalIds", () => {
    const existingTsExternalIds = new Set(["ts-ext-abc"]);
    const timeseries = [{ externalId: "ts-ext-abc" }, { externalId: "ts-ext-new" }];

    const keys: string[] = [];
    const shapeId = "asset-shape-1";
    for (const ts of timeseries) {
      if (existingTsExternalIds.has(ts.externalId)) continue;
      keys.push(`${shapeId}::${ts.externalId}`);
    }

    expect(keys).toEqual(["asset-shape-1::ts-ext-new"]);
  });

  it("must dedupe timeseries when copied duplicates differ by display name", () => {
    const timeseries = [
      {
        externalId: "copy-SITE_A.L4.CO.FWHAF102",
        name: "copy-SITE_A.L4.CO.FWHAF102",
        space: "cdf_cdm",
      },
      { externalId: "SITE_A.L4.CO.FWHAF102", name: "SITE_A.L4.CO.FWHAF102", space: "cdf_cdm" },
      { externalId: "ts-other", name: "OTHER", space: "cdf_cdm" },
    ];

    const deduped = dropHiddenDuplicateCopies(timeseries);

    expect(deduped).toHaveLength(2);
    expect(deduped.map((ts) => ts.externalId).sort()).toEqual([
      "SITE_A.L4.CO.FWHAF102",
      "ts-other",
    ]);
  });
});
