import { latestBlueprintNetworkFlatShapeCount } from "@/Blueprint/hooks/useQuery/blueprintNetworkFetchMeta";
import type { BlueprintDefinition } from "@/Blueprint/typings";
import {
  countFlatOrnateShapes,
  isIncompleteRuleGraphSave,
  isIncompleteShapeSave,
  maxFlatShapeBaseline,
} from "@/Blueprint/utils/blueprint-load-utils";
import { collectCanvasTsExternalIds } from "@/Blueprint/utils/canvas-timeseries-ids";
import { countShapesRemovedSince } from "@/Blueprint/utils/save-robustness";
import type { OrnateShapeObject } from "@/ornate/ornate";

export type ExportGuardInput = {
  externalId: string;
  exportedShapes: OrnateShapeObject[] | undefined;
  /** Number of nodes the export could not serialize (they count as removed on purpose). */
  exportFailedCount: number;
  /** The blueprint the save is built on (rule graph already merged in). */
  base: BlueprintDefinition;
  lastSaved: BlueprintDefinition | undefined;
  canvasLoadSettled: boolean;
  /** `history.canUndo` of the viewer. */
  canUndo: boolean;
  /** `blueprintService.isRuleLoadComplete(externalId) === true`. */
  ruleLoadComplete: boolean;
};

export type ExportGuardResult =
  | { ok: true }
  | { ok: false; kind: "empty" }
  | {
      ok: false;
      kind: "incomplete-count";
      exportFlatCount: number;
      shapeBaseline: number | undefined;
      removedOnPurpose: number;
    }
  | { ok: false; kind: "ts-dropped"; priorTsCount: number; exportTsCount: number }
  | { ok: false; kind: "rules-incomplete" };

/**
 * Decides whether a canvas export is complete enough to persist (save or local draft). Shapes only
 * leave a fully loaded canvas through user actions, and every one of those is an undo step; without
 * one, a shrunken export means loading isn't done. This is the exact logic `onSave` always used,
 * extracted so the local draft writer applies the same rules.
 */
export function checkExportComplete(input: ExportGuardInput): ExportGuardResult {
  const { exportedShapes, base, lastSaved, externalId } = input;
  const removalsAreUserActions = input.canvasLoadSettled && input.canUndo;

  // Never overwrite a blueprint that has shapes with an empty export.
  if (!exportedShapes?.length && base.ornateShapes?.length && !removalsAreUserActions) {
    return { ok: false, kind: "empty" };
  }

  // Never save when the flat export is much smaller than the loaded/DMS state.
  const exportFlatCount = countFlatOrnateShapes(exportedShapes);
  const shapeBaseline = maxFlatShapeBaseline(
    latestBlueprintNetworkFlatShapeCount(externalId),
    countFlatOrnateShapes(base.ornateShapes),
    countFlatOrnateShapes(lastSaved?.ornateShapes)
  );
  const removedOnPurpose =
    (removalsAreUserActions
      ? countShapesRemovedSince(lastSaved?.ornateShapes, exportedShapes)
      : 0) + input.exportFailedCount;
  const expectedFlatCount =
    shapeBaseline === undefined ? undefined : Math.max(0, shapeBaseline - removedOnPurpose);
  if (isIncompleteShapeSave(exportFlatCount, expectedFlatCount)) {
    return {
      ok: false,
      kind: "incomplete-count",
      exportFlatCount,
      shapeBaseline,
      removedOnPurpose,
    };
  }

  const priorTsCount = collectCanvasTsExternalIds(base.ornateShapes).size;
  const exportTsCount = collectCanvasTsExternalIds(exportedShapes).size;
  if (priorTsCount > 0 && exportTsCount < priorTsCount) {
    return { ok: false, kind: "ts-dropped", priorTsCount, exportTsCount };
  }

  if (!input.ruleLoadComplete && isIncompleteRuleGraphSave(base, lastSaved)) {
    return { ok: false, kind: "rules-incomplete" };
  }

  return { ok: true };
}
