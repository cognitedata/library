import { Button, Tooltip } from "@cognite/cogs.js";
import type { Node } from "konva/lib/Node";
import { useCallback, useEffect, useState } from "react";
import { v4 as uuid } from "uuid";

import { createLogger } from "@/utils/logger";
import { perfSpan } from "@/utils/perf";

import { VIEW_ONLY_REASON } from "../../../../actions/availability";
import { HISTORY_LABELS } from "../../../../history/labels";
import { LOCKED_REASON } from "../../../../lock/frozen";
import type { OrnateFileURLConfig, OrnateShapeConfig } from "../../../../shapes";
import { FileURL } from "../../../../shapes";
import { isSplitPage, savedDocumentAttrs } from "../../../../split-pages";

import type { ControlProps } from "./types";

const log = createLogger("DocumentControl");

export const DocumentControl: React.FC<ControlProps> = ({ nodes, instance }) => {
  const [currentPage, setCurrentPage] = useState<number>();
  const [maxPages, setMaxPages] = useState<number>();

  const setData = useCallback(() => {
    const fileGroup = nodes[0];
    const attrs = fileGroup?.attrs;
    if (attrs?.type !== "FILE_URL") {
      setCurrentPage(undefined);
      setMaxPages(undefined);
      return;
    }
    const { PDFCurrentPage, PDFMaxPages } = attrs;
    setCurrentPage(PDFCurrentPage);
    setMaxPages(PDFMaxPages);
  }, [nodes]);

  useEffect(() => {
    setData();
  }, [setData]);

  const handleExplodeToPages = () => {
    if (instance.readOnly || nodes[0]?.attrs?.locked === true) return;
    const fileGroup = nodes[0];
    if (!fileGroup || fileGroup.attrs?.type !== "FILE_URL" || !maxPages) return;
    if (isSplitPage(fileGroup)) return;
    const endSpan = perfSpan("canvas:split");

    const config = savedDocumentAttrs(fileGroup.attrs);
    const fileGroupId = fileGroup.id();
    const baseX = fileGroup.attrs?.x || 0;
    const baseY = fileGroup.attrs?.y || 0;
    const baseWidth = fileGroup.attrs?.width || 800;

    // Gap between exploded pages
    const GAP = 50;

    log.debug("Starting explode with maxPages:", maxPages);

    // Capture external state (rule groups) before it changes so undo can restore it.
    instance.history.refreshMeta();

    // Destroy linked annotation shapes for this file so they are recreated
    // fresh per-page by each new FileURL's onAnnotationsLoad callback.
    const removedShapeIds: string[] = [];
    instance.stage?.find(".drawing").forEach((node) => {
      if (
        node.getAttr("parentFileId") === fileGroupId &&
        !node.getAttr("parentAssetShapeId") // preserve TS shapes — they get remapped after explode
      ) {
        if (node.id()) removedShapeIds.push(node.id());
        node.destroy();
      }
    });

    // Destroy the original FileURL group
    fileGroup.destroy();
    log.debug("Destroyed original FileURL");

    // Create new FileURL shapes for each page — each gets a unique id so DMS
    // externalIds don't collide (they're derived from blueprintId + shape.attrs.id).
    // Merge Blueprint fileUrl hooks from CogniteOrnate — attrs alone omit getURLFunc / onAnnotationsLoad.
    const fileUrlMerge = instance.getFileUrlExplodeMerge?.() ?? {};
    const newShapes: FileURL[] = [];

    for (let pageNum = 1; pageNum <= maxPages; pageNum++) {
      const offsetX = baseX + (pageNum - 1) * (baseWidth + GAP);

      const pageShape = new FileURL({
        ...config,
        ...fileUrlMerge,
        id: uuid(), // unique per page — prevents duplicate DMS externalIds
        x: offsetX,
        y: baseY,
        pageNumber: pageNum,
        splitPage: true,
        splitSourceId: fileGroupId,
        // Every page loads its own annotations (the original's rects were removed above).
        skipAnnotationsOnLoad: false,
      } as OrnateFileURLConfig);

      // Set attributes so controls are visible while the PDF loads
      pageShape.shape.setAttr("PDFCurrentPage", pageNum);
      pageShape.shape.setAttr("PDFMaxPages", maxPages);

      newShapes.push(pageShape);
    }

    delete instance.groups[fileGroupId];

    // Add all new FileURL shapes to canvas
    instance.addShape(newShapes);
    instance.syncDrawingGroupRegistryFromMainLayer();
    log.debug("Added", newShapes.length, "new FileURL shapes");
    // Linked shapes are recreated asynchronously by each FileURL's onAnnotationsLoad;
    // that callback calls moveToTop() so they appear above the PDF groups.

    // Select the first page
    if (newShapes.length > 0) {
      instance.transformer.setSelectedNodes([newShapes[0].shape as Node<OrnateShapeConfig>]);
    }

    instance.stage?.fire("explodePages", {
      oldShapeId: fileGroupId,
      newShapeIds: newShapes.map((s) => s.shape.id()).filter(Boolean),
      removedShapeIds,
    });

    instance.moveTimeseriesLinkedDrawingShapesToTop();

    // One undo step: the document goes, the pages come. Annotation rects hydrate later and are
    // dropped together with their page when the step is undone.
    instance.emitSaveEvent({ history: HISTORY_LABELS.splitDocument });
    endSpan();

    // Reset state
    setCurrentPage(1);
    log.debug("Explode complete");
  };

  if (!maxPages || maxPages <= 1) return null;

  if (nodes[0] && isSplitPage(nodes[0])) {
    return (
      <span className="min-w-8 px-1 text-center text-[13px] leading-none">
        {currentPage} / {maxPages}
      </span>
    );
  }

  const splitBlockedReason = instance.readOnly
    ? VIEW_ONLY_REASON
    : nodes[0]?.attrs?.locked === true
      ? LOCKED_REASON
      : undefined;

  return (
    <div className="flex items-center gap-1">
      <span className="min-w-8 px-1 text-center text-[13px] leading-none">
        {currentPage} / {maxPages}
      </span>
      <Tooltip content={splitBlockedReason ?? "Split into pages"} position="bottom">
        <span className="inline-flex">
          <Button
            type="ghost"
            icon="Split"
            onClick={handleExplodeToPages}
            aria-label="Split into pages"
            disabled={splitBlockedReason !== undefined}
          />
        </span>
      </Tooltip>
    </div>
  );
};
