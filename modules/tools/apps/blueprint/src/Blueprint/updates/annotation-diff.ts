import {
  annotationPassesFilters,
  canonicalDiagramAnnotationId,
  diagramAnnotationBoundsOnSheet,
  extractDiagramAnnotationIdFromShapeKey,
  isDiagramAnnotationShape,
  isDiagramAnnotationSuppressed,
} from "@/Blueprint/utils/annotation-canvas";
import { konvaNodeRuleKey } from "@/Blueprint/utils/rule-shape-keys";
import type { OrnateFileAnnotation } from "@/ornate/shapes/file-url/types";
import type Konva from "konva";

import {
  annotationAssetOf,
  linkedAssetOf,
  readAnnotationAsset,
  readAnnotationBox,
  sameAsset,
} from "./annotation-record";
import type { UpdateChangeGroup, UpdateRect, UpdateRow } from "./types";

/** An annotation counts as moved when an edge or its size moved by more than this share of its page. */
export const ANNOTATION_MOVE_TOLERANCE = 0.002;

export type AnnotationBox = {
  id: string;
  name: string;
  assetExternalId: string;
  assetSpace?: string;
  /** Where the box is on the canvas. */
  rect?: UpdateRect;
};

export type BoxUpdate = { box: AnnotationBox; annotation: OrnateFileAnnotation };

export type SheetAnnotationDiff = {
  /** In CDF on this sheet's page, not on the blueprint and not removed by the user. */
  added: OrnateFileAnnotation[];
  /** On the blueprint, but gone from CDF or rejected there. */
  removed: AnnotationBox[];
  assetChanged: BoxUpdate[];
  moved: BoxUpdate[];
};

export function annotationPage(annotation: OrnateFileAnnotation): number {
  return Number(annotation.metadata?.page) || 1;
}

export function sheetPage(sheet: Konva.Node): number {
  return Number(sheet.getAttr("pageNumber")) || 1;
}

/** Ids a rect of `annotationId` on `sheetId` can have: current, legacy prefixed and primary. */
export function diagramRectIdCandidates(annotationId: string, sheetId: string): string[] {
  return [
    `${annotationId}-shape-${sheetId}`,
    `${sheetId}-${annotationId}-shape-${sheetId}`,
    `${annotationId}-shape`,
  ];
}

/** The CDF edge a diagram box shows. */
export function boxEdgeId(box: Konva.Node, sheetId: string): string | undefined {
  const annotationId = extractDiagramAnnotationIdFromShapeKey(konvaNodeRuleKey(box), sheetId);
  return annotationId ? canonicalDiagramAnnotationId(annotationId, sheetId) : undefined;
}

/** Diagram annotation boxes by sheet id. Shapes users drew or linked themselves never match. */
export function indexDiagramBoxesBySheet(mainLayer: Konva.Layer): Map<string, Konva.Node[]> {
  const bySheet = new Map<string, Konva.Node[]>();
  for (const node of mainLayer.find((candidate: Konva.Node) =>
    isDiagramAnnotationShape(candidate)
  )) {
    const sheetId = String(node.getAttr("parentFileId"));
    const boxes = bySheet.get(sheetId);
    if (boxes) boxes.push(node);
    else bySheet.set(sheetId, [node]);
  }
  return bySheet;
}

/** Every id on the canvas. */
export function canvasNodeIds(mainLayer: Konva.Layer): Set<string> {
  const ids = new Set<string>();
  for (const node of mainLayer.find(() => true)) {
    const id: unknown = node.getAttr("id");
    if (id !== undefined && id !== null && id !== "") ids.add(String(id));
  }
  return ids;
}

function trimmed(value: unknown): string {
  return value === undefined || value === null ? "" : String(value).trim();
}

function boxRect(box: Konva.Node): UpdateRect | undefined {
  const layer = box.getLayer();
  if (!layer) return undefined;
  const { x, y, width, height } = box.getClientRect({ relativeTo: layer });
  return [x, y, width, height].every(Number.isFinite) ? { x, y, width, height } : undefined;
}

function describeBox(box: Konva.Node): AnnotationBox {
  const assetSpace = trimmed(box.getAttr("coreAssetSpace"));
  const rect = boxRect(box);
  return {
    id: konvaNodeRuleKey(box),
    name: trimmed(box.getAttr("coreAssetName")),
    assetExternalId: trimmed(box.getAttr("coreAssetExternalId")),
    ...(assetSpace ? { assetSpace } : {}),
    ...(rect ? { rect } : {}),
  };
}

/**
 * CDF's annotation links a different asset node than it did when the box was placed. A re-link by
 * the user is not a change, and neither is a box that already shows CDF's link. Boxes without a
 * record never change.
 */
function assetChanged(box: Konva.Node, annotation: OrnateFileAnnotation): boolean {
  const recorded = readAnnotationAsset(box);
  if (!recorded) return false;
  const now = annotationAssetOf(annotation);
  return !sameAsset(recorded, now) && !sameAsset(linkedAssetOf(box), now);
}

/**
 * CDF's bbox is off the one the box was placed from by more than the tolerance (page-normalized,
 * so relative to the sheet). Where the user put the box doesn't count. Boxes without a record never
 * move.
 */
function annotationMoved(box: Konva.Node, annotation: OrnateFileAnnotation): boolean {
  const recorded = readAnnotationBox(box);
  if (!recorded) return false;
  const now = [annotation.x, annotation.y, annotation.width, annotation.height];
  return now.some((value, i) => Math.abs(value - recorded[i]) > ANNOTATION_MOVE_TOLERANCE);
}

export type SheetDiffInput = {
  /** A loaded sheet (its page content is on the canvas). */
  sheet: Konva.Node;
  /** The sheet's file's annotations in CDF (every page), with this sheet's annotation ids. */
  annotations: readonly OrnateFileAnnotation[];
  boxes: readonly Konva.Node[];
  /** Annotations the user removed from this sheet. */
  suppressed: Set<string>;
  canvasIds: ReadonlySet<string>;
};

/** A sheet id (UUID) and its dash at the start of an annotation id. */
const SHEET_ID_PREFIX = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}-/i;

/**
 * The CDF edge a box stands for. Pages split by 1.0.x kept boxes whose id starts with ANOTHER
 * page's sheet id (`<otherSheet>-<edge>-shape-<sheet>`); without this every such box read as
 * removed and its annotation as new.
 */
function matchingEdgeId(
  edgeId: string | undefined,
  byEdge: ReadonlyMap<string, unknown>
): string | undefined {
  if (!edgeId || byEdge.has(edgeId)) return edgeId;
  const withoutSheet = edgeId.replace(SHEET_ID_PREFIX, "");
  return withoutSheet !== edgeId && byEdge.has(withoutSheet) ? withoutSheet : edgeId;
}

/** How the sheet's diagram boxes differ from its annotations in CDF. */
export function diffSheetAnnotations({
  sheet,
  annotations,
  boxes,
  suppressed,
  canvasIds,
}: SheetDiffInput): SheetAnnotationDiff {
  const sheetId = sheet.id();
  const page = sheetPage(sheet);
  const byEdge = new Map<string, OrnateFileAnnotation>();
  for (const annotation of annotations) {
    if (annotation.metadata?.status === "rejected") continue;
    byEdge.set(canonicalDiagramAnnotationId(annotation.id, sheetId), annotation);
  }

  const diff: SheetAnnotationDiff = { added: [], removed: [], assetChanged: [], moved: [] };
  const onSheet = new Set<string>();
  for (const box of boxes) {
    const edgeId = matchingEdgeId(boxEdgeId(box, sheetId), byEdge);
    if (!edgeId) continue;
    onSheet.add(edgeId);
    const annotation = byEdge.get(edgeId);
    if (!annotation) {
      diff.removed.push(describeBox(box));
      continue;
    }
    // Rects of another page of the document, and rects whose annotation no longer links an asset
    // (hydration would not create them, but they may be older), are left alone.
    if (annotationPage(annotation) !== page || !annotationPassesFilters(annotation)) continue;
    if (assetChanged(box, annotation)) {
      diff.assetChanged.push({ box: describeBox(box), annotation });
    }
    if (annotationMoved(box, annotation)) diff.moved.push({ box: describeBox(box), annotation });
  }

  for (const annotation of annotations) {
    if (annotationPage(annotation) !== page || !annotationPassesFilters(annotation)) continue;
    if (onSheet.has(canonicalDiagramAnnotationId(annotation.id, sheetId))) continue;
    if (isDiagramAnnotationSuppressed(suppressed, annotation.id, sheetId)) continue;
    if (diagramRectIdCandidates(annotation.id, sheetId).some((id) => canvasIds.has(id))) continue;
    diff.added.push(annotation);
  }
  return diff;
}

export function isEmptyAnnotationDiff(diff: SheetAnnotationDiff): boolean {
  return (
    diff.added.length === 0 &&
    diff.removed.length === 0 &&
    diff.assetChanged.length === 0 &&
    diff.moved.length === 0
  );
}

function assetRow(annotation: OrnateFileAnnotation): Pick<UpdateRow, "title" | "detail"> {
  const externalId = trimmed(annotation.metadata?.assetExternalId);
  return { title: trimmed(annotation.metadata?.text) || externalId, detail: externalId };
}

const boxTitle = (box: AnnotationBox) => box.name || box.assetExternalId || "Unlinked annotation";

const bboxKey = (a: OrnateFileAnnotation) =>
  [a.x, a.y, a.width, a.height].map((n) => Math.round(n * 10_000)).join(",");

/** Row keys: one definition, used to list a change, to remember an answer and to apply it. */
export const annotationRowKeys = {
  added: (annotation: OrnateFileAnnotation, sheetId: string) =>
    `${canonicalDiagramAnnotationId(annotation.id, sheetId)}:${trimmed(annotation.metadata?.assetExternalId)}`,
  removed: (box: AnnotationBox) => box.id,
  assetChanged: ({ box, annotation }: BoxUpdate) =>
    `${box.id}:${trimmed(annotation.metadata?.assetSpace)}:${assetRow(annotation).detail}`,
  moved: ({ box, annotation }: BoxUpdate) => `${box.id}:${bboxKey(annotation)}`,
};

/** What the diff keeps once only the rows with these keys are accepted; all of it without keys. */
export function filterAnnotationDiff(
  diff: SheetAnnotationDiff,
  sheetId: string,
  accepted?: ReadonlySet<string>
): SheetAnnotationDiff {
  if (!accepted) return diff;
  return {
    added: diff.added.filter((annotation) =>
      accepted.has(annotationRowKeys.added(annotation, sheetId))
    ),
    removed: diff.removed.filter((box) => accepted.has(annotationRowKeys.removed(box))),
    assetChanged: diff.assetChanged.filter((update) =>
      accepted.has(annotationRowKeys.assetChanged(update))
    ),
    moved: diff.moved.filter((update) => accepted.has(annotationRowKeys.moved(update))),
  };
}

const byTitle = (a: UpdateRow, b: UpdateRow) => a.title.localeCompare(b.title);

function assetChangeRow(update: BoxUpdate): UpdateRow {
  const { box, annotation } = update;
  const row = assetRow(annotation);
  const space = trimmed(annotation.metadata?.assetSpace);
  const key = annotationRowKeys.assetChanged(update);
  const tagChange = {
    from: box.name || box.assetExternalId || "No asset",
    to: row.title || row.detail || "No asset",
  };
  if (box.assetExternalId && box.assetExternalId !== row.detail) {
    return {
      key,
      kind: "assetChanged",
      tagChange,
      title: row.title,
      detail: `${row.detail} (was ${box.assetExternalId})`,
    };
  }
  if (box.assetSpace && space && box.assetSpace !== space) {
    return {
      key,
      kind: "assetChanged",
      tagChange,
      title: row.title,
      detail: `${row.detail} (space changed from ${box.assetSpace} to ${space})`,
    };
  }
  return { key, kind: "assetChanged", tagChange, ...row };
}

export type DiffGroupContext = {
  /** The sheet, to place the boxes CDF adds or moves on it. */
  sheet: Konva.Node;
  mainLayer: Konva.Layer | undefined;
  /** Rule keys of locked boxes: their changes are listed but can't be accepted. */
  lockedIds?: ReadonlySet<string>;
  /** Marks every row as following another change (a new document version). */
  dependsOn?: string;
  /** Why locked boxes can't change. */
  lockedReason?: string;
};

/** The Updates tab's groups for a sheet; empty groups are left out. */
export function annotationDiffGroups(
  diff: SheetAnnotationDiff,
  sheetId: string,
  context?: DiffGroupContext
): UpdateChangeGroup[] {
  const groups: UpdateChangeGroup[] = [];
  const boundsOf = (annotation: OrnateFileAnnotation): UpdateRect | undefined =>
    context
      ? diagramAnnotationBoundsOnSheet(context.sheet, annotation, context.mainLayer)
      : undefined;
  const decorate = (row: UpdateRow, boxId?: string): UpdateRow => ({
    ...row,
    ...(boxId !== undefined && context?.lockedIds?.has(boxId)
      ? { blocked: context.lockedReason ?? "This box is locked." }
      : {}),
    ...(context?.dependsOn !== undefined ? { dependsOn: context.dependsOn } : {}),
  });
  const withGeometry = (
    row: UpdateRow,
    geometry: Pick<UpdateRow, "before" | "after">
  ): UpdateRow => ({
    ...row,
    ...(geometry.before ? { before: geometry.before } : {}),
    ...(geometry.after ? { after: geometry.after } : {}),
  });
  const add = (id: string, label: string, rows: UpdateRow[]) => {
    if (rows.length > 0) groups.push({ id, label, rows: rows.sort(byTitle) });
  };
  add(
    "added",
    "Added",
    diff.added.map((annotation) =>
      decorate(
        withGeometry(
          {
            key: annotationRowKeys.added(annotation, sheetId),
            kind: "added",
            ...assetRow(annotation),
          },
          { after: boundsOf(annotation) }
        )
      )
    )
  );
  add(
    "removed",
    "Removed",
    diff.removed.map((box) =>
      decorate(
        withGeometry(
          {
            key: annotationRowKeys.removed(box),
            kind: "removed",
            title: boxTitle(box),
            detail: box.assetExternalId,
          },
          { before: box.rect }
        ),
        box.id
      )
    )
  );
  add(
    "assetChanged",
    "Asset changed",
    diff.assetChanged.map((update) =>
      decorate(withGeometry(assetChangeRow(update), { before: update.box.rect }), update.box.id)
    )
  );
  add(
    "moved",
    "Moved",
    diff.moved.map((update) =>
      decorate(
        withGeometry(
          { key: annotationRowKeys.moved(update), kind: "moved", ...assetRow(update.annotation) },
          { before: update.box.rect, after: boundsOf(update.annotation) }
        ),
        update.box.id
      )
    )
  );
  return groups;
}
