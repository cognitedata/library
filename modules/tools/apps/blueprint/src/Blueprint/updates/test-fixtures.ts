import {
  createDiagramAnnotationRect,
  diagramAnnotationPreviewBoundsOnMainLayer,
  placeDiagramAnnotationRect,
} from "@/Blueprint/utils/annotation-canvas";
import { CogniteOrnate } from "@/ornate/ornate";
import type { OrnateFileURLConfig } from "@/ornate/shapes/file-url/file-url";
import type { OrnateFileAnnotation } from "@/ornate/shapes/file-url/types";
import { mountOrnateContainer } from "@/test-utils/konva-mock";
import Konva from "konva";
import { type Mock, vi } from "vitest";

import type { FetchAnnotations, FileExists } from "./annotation-source";

/** Test helpers: a real canvas with loaded sheets and the boxes hydration would give them. */

export const FILE_SPACE = "sp_site_a_drawings";

export function createTestCanvas(hostId: string): CogniteOrnate {
  mountOrnateContainer(hostId);
  const ornate = new CogniteOrnate({ container: `#${hostId}` });
  ornate.history.rebase();
  return ornate;
}

export type TestSheetOptions = {
  id: string;
  file?: string;
  x?: number;
  y?: number;
  width?: number;
  height?: number;
  scale?: number;
  pageNumber?: number;
  split?: boolean;
  maxPages?: number;
  locked?: boolean;
  /** False: the sheet has no page content (its document couldn't be opened). */
  loaded?: boolean;
  fileReference?: false;
};

/** A FILE_URL sheet whose page content has loaded, like `FileURL.mountPdfContent` leaves it. */
export function addTestSheet(ornate: CogniteOrnate, options: TestSheetOptions): Konva.Group {
  const { id, file = "068-195-0406_Rev5.pdf", width = 1000, height = 800, scale = 1 } = options;
  const sheet = new Konva.Group({
    id,
    type: "FILE_URL",
    name: "FILE_URL",
    x: options.x ?? 0,
    y: options.y ?? 0,
    width,
    height,
    scaleX: scale,
    scaleY: scale,
    fileName: file,
    pageNumber: options.pageNumber ?? 1,
    ...(options.fileReference === false
      ? {}
      : { fileReference: { space: FILE_SPACE, externalId: file } }),
    ...(options.split ? { splitPage: true, splitSourceId: `${file}-doc` } : {}),
    ...(options.maxPages ? { PDFMaxPages: options.maxPages } : {}),
    ...(options.locked ? { locked: true } : {}),
  });
  if (options.loaded !== false) {
    const content = new Konva.Group({ name: "pdf-content", width, height, preventSerialize: true });
    content.add(new Konva.Image({ image: undefined, width, height, preventSerialize: true }));
    sheet.add(content);
  }
  ornate.layers.main.add(sheet);
  return sheet;
}

export type TestAnnotation = {
  edge: string;
  x?: number;
  y?: number;
  width?: number;
  height?: number;
  asset?: string;
  assetSpace?: string;
  text?: string;
  status?: string;
  page?: number;
  resourceType?: string;
};

/** An annotation as `getAnnotationsFromCDF` returns it for the sheet `sheetId`. */
export function annotationFor(sheetId: string, input: TestAnnotation): OrnateFileAnnotation {
  const asset = input.asset ?? `asset-${input.edge}`;
  return {
    id: `${sheetId}-${input.edge}`,
    x: input.x ?? 0.1,
    y: input.y ?? 0.1,
    width: input.width ?? 0.05,
    height: input.height ?? 0.02,
    resourceType: input.resourceType ?? "Asset",
    source: "dms",
    metadata: {
      assetExternalId: asset,
      assetSpace: input.assetSpace ?? "sp_assets",
      status: input.status ?? "approved",
      text: input.text ?? `Name of ${asset}`,
      page: input.page ?? 1,
    },
  };
}

/**
 * Adds the box hydration creates for `input` on `sheet` (over the preview `FileURL` puts on the
 * page, which records the annotation on the box) and keeps it in the history baseline. `legacy`
 * leaves the record out, like boxes saved before it existed.
 */
export function hydrateTestBox(
  ornate: CogniteOrnate,
  sheet: Konva.Group,
  input: TestAnnotation,
  options: { legacy?: boolean } = {}
): Konva.Node {
  const annotation = annotationFor(sheet.id(), input);
  const content = sheet.findOne(".pdf-content");
  if (!(content instanceof Konva.Group)) throw new Error(`Sheet ${sheet.id()} has no page content`);
  const preview = new Konva.Rect({
    x: annotation.x * content.width(),
    y: annotation.y * content.height(),
    width: annotation.width * content.width(),
    height: annotation.height * content.height(),
    stroke: "transparent",
    strokeWidth: 1,
    name: "annotation",
    preventSerialize: true,
  });
  content.add(preview);
  const rect = createDiagramAnnotationRect({
    annotation,
    shapeId: `${annotation.id}-shape-${sheet.id()}`,
    fileId: sheet.id(),
    pageNumber: input.page ?? 1,
    bounds: diagramAnnotationPreviewBoundsOnMainLayer(preview, ornate.layers.main),
    stage: ornate.stage,
  });
  ornate.addShape([rect]);
  if (!options.legacy) placeDiagramAnnotationRect(rect.shape, preview, ornate.layers.main);
  ornate.history.adoptSystemNodes([rect.shape]);
  return rect.shape;
}

/** CDF reads backed by annotations per file external id. */
export function fakeCdfReads(
  annotationsByFile: Record<string, TestAnnotation[]>,
  existingFiles?: readonly string[]
): { fetchAnnotations: Mock<FetchAnnotations>; fileExists: Mock<FileExists> } {
  return {
    fetchAnnotations: vi.fn<FetchAnnotations>(async (config: OrnateFileURLConfig) =>
      (annotationsByFile[config.fileReference?.externalId ?? ""] ?? []).map((input) =>
        annotationFor(config.id, input)
      )
    ),
    fileExists: vi.fn<FileExists>(
      async ({ externalId }) =>
        existingFiles?.includes(externalId) ?? externalId in annotationsByFile
    ),
  };
}

export function boxIdsOf(ornate: CogniteOrnate, sheetId: string): string[] {
  return ornate.layers.main
    .find((node: Konva.Node) => node.getAttr("parentFileId") === sheetId)
    .map((node) => node.id())
    .sort();
}
