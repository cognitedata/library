import { getLimits } from "@/app-config";
import type { CogniteClient, NodeOrEdgeCreate, PropertyValueGroupV3 } from "@cognite/sdk";

import { assertCDFNode, extractInstanceProps } from "@/utils/cdf";
import type { CanvasShapeInstance } from "@/utils/cdf/blueprint-types";
import { BLUEPRINT_SPACE, CANVAS_SHAPE_VIEW } from "@/utils/cdf/blueprint-views";
import { sleep, withDmsLeafRetry } from "@/utils/cdf/dms-concurrency";

import { canvasShapeViewPropertyPath } from "./blueprint-dms-helpers";
import {
  resolveTier1FilterColumns,
  tier1NeedsBackfill,
  tier1PropertiesForUpsert,
} from "./canvasShapeFilterFields";

export type BackfillCanvasShapeTier1Result = {
  scanned: number;
  updated: number;
  skipped: number;
  dryRun: boolean;
};

export type ValidateCanvasShapeTier1Result = {
  blueprintExternalId: string;
  viewVersion: string;
  /** Shapes returned by list on CanvasShape/{viewVersion} + blueprint filter. */
  scanned: number;
  withCoreAssetExternalId: number;
  withCoreTimeseriesExternalId: number;
  withAttrsName: number;
  /** Still missing column values extractable from shapeConfig. */
  needsBackfill: number;
  sampleNeedingBackfill: string[];
};

/** List CanvasShape nodes for a blueprint (current CANVAS_SHAPE_VIEW version). */
export async function listCanvasShapesForBlueprint(
  client: CogniteClient,
  blueprintExternalId: string
): Promise<CanvasShapeInstance[]> {
  const blueprintRef = { space: BLUEPRINT_SPACE, externalId: blueprintExternalId };
  const shapes: CanvasShapeInstance[] = [];
  let cursor: string | undefined;

  do {
    const res = await withDmsLeafRetry("list CanvasShape by blueprint", () =>
      client.instances.list({
        instanceType: "node",
        sources: [
          {
            source: {
              type: "view",
              space: CANVAS_SHAPE_VIEW.space,
              externalId: CANVAS_SHAPE_VIEW.externalId,
              version: CANVAS_SHAPE_VIEW.version,
            },
          },
        ],
        filter: {
          equals: {
            property: canvasShapeViewPropertyPath("blueprint"),
            value: blueprintRef,
          },
        },
        limit: 1000,
        cursor,
      })
    );
    cursor = res.nextCursor;
    for (const node of res.items || []) {
      shapes.push(
        extractInstanceProps<CanvasShapeInstance>(assertCDFNode(node), CANVAS_SHAPE_VIEW)
      );
    }
    if (cursor) await sleep(25);
  } while (cursor);

  return shapes;
}

/** Summarize Tier 1 column population without writing. */
export async function validateCanvasShapeTier1ForBlueprint(
  client: CogniteClient,
  blueprintExternalId: string
): Promise<ValidateCanvasShapeTier1Result> {
  const shapes = await listCanvasShapesForBlueprint(client, blueprintExternalId);
  let withCoreAssetExternalId = 0;
  let withCoreTimeseriesExternalId = 0;
  let withAttrsName = 0;
  let needsBackfill = 0;
  const sampleNeedingBackfill: string[] = [];

  for (const shape of shapes) {
    if (shape.coreAssetExternalId?.trim()) withCoreAssetExternalId += 1;
    if (shape.coreTimeseriesExternalId?.trim()) withCoreTimeseriesExternalId += 1;
    if (shape.attrsName?.trim()) withAttrsName += 1;
    const resolved = resolveTier1FilterColumns(shape);
    if (tier1NeedsBackfill(shape, resolved)) {
      needsBackfill += 1;
      if (sampleNeedingBackfill.length < 5) {
        sampleNeedingBackfill.push(shape.externalId);
      }
    }
  }

  return {
    blueprintExternalId,
    viewVersion: CANVAS_SHAPE_VIEW.version,
    scanned: shapes.length,
    withCoreAssetExternalId,
    withCoreTimeseriesExternalId,
    withAttrsName,
    needsBackfill,
    sampleNeedingBackfill,
  };
}

/**
 * Backfill Tier 1 filter columns on CanvasShape from shapeConfig.attrs.
 * Run after datamodel deploy; before or alongside app that strips JSON keys.
 */
export async function backfillCanvasShapeTier1ForBlueprint(
  client: CogniteClient,
  blueprintExternalId: string,
  options?: { dryRun?: boolean }
): Promise<BackfillCanvasShapeTier1Result> {
  const dryRun = options?.dryRun === true;
  const shapes = await listCanvasShapesForBlueprint(client, blueprintExternalId);

  let updated = 0;
  let skipped = 0;
  const pending: NodeOrEdgeCreate[] = [];

  const flush = async () => {
    if (pending.length === 0 || dryRun) {
      pending.length = 0;
      return;
    }
    const batch = pending.splice(0, pending.length);
    await withDmsLeafRetry("backfill upsert CanvasShape tier1", () =>
      client.instances.upsert({
        items: batch,
      })
    );
    await sleep(25);
  };

  for (const shape of shapes) {
    const resolved = resolveTier1FilterColumns(shape);
    if (!tier1NeedsBackfill(shape, resolved)) {
      skipped += 1;
      continue;
    }
    updated += 1;
    pending.push({
      instanceType: "node",
      externalId: shape.externalId,
      space: shape.space || BLUEPRINT_SPACE,
      sources: [
        {
          source: {
            type: "view",
            space: CANVAS_SHAPE_VIEW.space,
            externalId: CANVAS_SHAPE_VIEW.externalId,
            version: CANVAS_SHAPE_VIEW.version,
          },
          // null is valid DMS upsert value (clears the field)
          properties: tier1PropertiesForUpsert(resolved) as PropertyValueGroupV3,
        },
      ],
    });
    if (pending.length >= getLimits().upsertBatchSize) {
      await flush();
    }
  }
  await flush();

  return { scanned: shapes.length, updated, skipped, dryRun };
}
