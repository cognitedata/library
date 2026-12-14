import { EmptyState } from "@/Blueprint/EmptyState";
import {
  BLUEPRINT_LABEL,
  TIME_SERIES_LABEL_INLINE,
  TIME_SERIES_LABEL_TITLE,
} from "@/Blueprint/consts/timeSeriesLabel";
import { Collapsible, CollapsibleContent, CollapsibleTrigger } from "@/components/aura/collapsible";
import { Button, Icon, Menu, Tooltip } from "@cognite/cogs.js";
import { IconChevronRight } from "@tabler/icons-react";
import type { Shape, ShapeConfig } from "konva/lib/Shape";
import { useCallback, useEffect, useMemo, useState } from "react";
import { useRecoilState } from "recoil";
import styled from "styled-components";
import { extendNavigatorInteractionPause } from "./navigator-interaction-gate";

import { activeBlueprintAnnotationLabelsAtom, activeBlueprintAtom } from "@/Blueprint/state";
import { isTimeSeriesChip } from "@/Blueprint/utils/annotation-targets";
import { flattenOrnateExport } from "@/ornate/ornate";
import { cn } from "@/utils";

import { AssetSelector } from "./AssetSelector";
import { DocumentCollapse } from "./DocumentCollapse";
import { ShapeSelector } from "./ShapeSelector";
import { TimeseriesSelector } from "./TimeseriesSelector";
import { orderDocumentsByPage } from "./document-order";
import { NavigatorSectionList, SearchNavigatorWrapper } from "./elements";
import type { SelectorProps } from "./types";

function isShape(item: unknown): item is Shape {
  return item != null && typeof item === "object" && "attrs" in item;
}

const subsectionTriggerClass =
  "flex w-full min-w-0 shrink items-center justify-between gap-1 border-0 bg-transparent px-2 py-1.5 text-left text-xs font-semibold uppercase tracking-wide text-gray-600";

/** A section header: the collapse trigger plus its action buttons, side by side. */
const sectionHeaderRowClass = "flex w-full shrink-0 items-center bg-white pr-2 hover:bg-gray-50";

const TriggerLabelWrapper = styled.div`
  display: flex;
  align-items: center;
  gap: 6px;
  flex: 1;
  min-width: 0;
`;

const TriggerActionsWrapper = styled.div`
  display: flex;
  align-items: center;
  gap: 4px;
  flex-shrink: 0;
  margin-left: 8px;
`;

const NAVIGATOR_LIST_CHUNK = 40;
const NAVIGATOR_SECTION_OPEN_EVENT = "navigator-section-open";

/** Grow visible list length in chunks so expanding a large section does not mount thousands of rows synchronously. */
function useProgressiveListLength(
  open: boolean,
  total: number,
  chunk = NAVIGATOR_LIST_CHUNK
): number {
  const [visible, setVisible] = useState(0);

  useEffect(() => {
    if (!open) {
      setVisible(0);
      return;
    }
    if (total <= chunk) {
      setVisible(total);
      return;
    }
    let count = chunk;
    setVisible(chunk);
    let timer: number | undefined;
    const tick = () => {
      count = Math.min(total, count + chunk);
      setVisible(count);
      if (count < total) {
        timer = window.setTimeout(tick, 0);
      }
    };
    timer = window.setTimeout(tick, 0);
    return () => window.clearTimeout(timer);
  }, [open, total, chunk]);

  return open ? visible : 0;
}

function isFileUrlShape(shape: Shape): boolean {
  return shape.attrs?.type === "FILE_URL";
}

export const Selector = ({
  shapes,
  onShapeClicked,
  onExistingAssetClicked,
  onExistingFileClicked,
  onOpenPopulateTimeSeries,
  onOpenPopulateDocuments,
}: SelectorProps) => {
  const [blueprint] = useRecoilState(activeBlueprintAtom);
  const [annotationLabels] = useRecoilState(activeBlueprintAnnotationLabelsAtom);
  const [documentsOpen, setDocumentsOpen] = useState(false);
  const [documentsMountReady, setDocumentsMountReady] = useState(false);
  const [assetsOpen, setAssetsOpen] = useState(false);
  const [timeseriesOpen, setTimeseriesOpen] = useState(false);
  const [shapesOpen, setShapesOpen] = useState(false);

  const filesInBlueprint = useMemo(() => {
    if (!documentsMountReady) return [];
    const rows = (blueprint?.ornateShapes ?? [])
      .filter((shape) => {
        const isFileUrl = shape.attrs?.type === "FILE_URL";
        const hasFileReference = Boolean(shape.attrs?.fileReference);
        return isFileUrl && hasFileReference;
      })
      .map((fileShape, index) => {
        const extRaw = fileShape.attrs.fileReference.externalId;
        const externalId = extRaw != null ? String(extRaw) : "";
        const idNum = Number(fileShape.attrs.fileReference.id);
        const id = Number.isFinite(idNum) && idNum !== 0 ? idNum : index;
        const pageRaw = fileShape.attrs?.PDFCurrentPage ?? fileShape.attrs?.pageNumber;
        const page = Math.max(1, Number(pageRaw) || 1);
        const dedupeKey = externalId.trim().length > 0 ? `ext:${externalId}` : `id:${id}`;
        const children = fileShape.children ?? [];
        const linkedFileAnnotationShapes = children.filter(
          (child: ShapeConfig) => child.attrs?.type === "FILE_ANNOTATION"
        );
        return {
          shapeId: String(fileShape.attrs.id ?? `file-shape-${index}`),
          id,
          externalId,
          type: String(fileShape.attrs.type),
          fileName: fileShape.attrs.fileName,
          page,
          dedupeKey,
          linkedFileAnnotationShapes,
        };
      });

    const orderedRows = orderDocumentsByPage(rows);

    const counts = new Map<string, number>();
    for (const r of orderedRows) {
      counts.set(r.dedupeKey, (counts.get(r.dedupeKey) ?? 0) + 1);
    }

    return orderedRows.map(({ dedupeKey, ...file }) => ({
      ...file,
      showPageSuffix: (counts.get(dedupeKey) ?? 0) > 1,
    }));
  }, [blueprint?.ornateShapes, documentsMountReady]);

  const annotationLabelById = useMemo(() => {
    const map = new Map<string, (typeof annotationLabels)[number]>();
    for (const label of annotationLabels) {
      map.set(label.id, label);
    }
    return map;
  }, [annotationLabels]);

  useEffect(() => {
    if (!documentsOpen) {
      setDocumentsMountReady(false);
      return;
    }
    let innerRaf = 0;
    const outerRaf = requestAnimationFrame(() => {
      innerRaf = requestAnimationFrame(() => {
        setDocumentsMountReady(true);
      });
    });
    return () => {
      cancelAnimationFrame(outerRaf);
      cancelAnimationFrame(innerRaf);
    };
  }, [documentsOpen]);

  const notifyNavigatorSectionOpen = useCallback(() => {
    extendNavigatorInteractionPause();
    document.dispatchEvent(new CustomEvent(NAVIGATOR_SECTION_OPEN_EVENT));
  }, []);

  const handleSectionOpenChange = useCallback(
    (open: boolean, setter: (v: boolean) => void) => {
      if (open) {
        notifyNavigatorSectionOpen();
        setter(true);
      } else {
        setter(false);
      }
    },
    [notifyNavigatorSectionOpen]
  );

  const uniqueShapes = useMemo(() => {
    const byId = new Map<string, Shape>();
    for (const shape of shapes) {
      const sid = String(shape.attrs?.id ?? "");
      if (sid) {
        byId.set(sid, shape);
      }
    }
    // Top-level canvas nodes omit nested FILE_ANNOTATION children; merge flattened blueprint shapes.
    for (const node of flattenOrnateExport(blueprint?.ornateShapes ?? [])) {
      const sid = String(node.attrs?.id ?? "");
      if (sid && !byId.has(sid) && isShape(node)) {
        byId.set(sid, node);
      }
    }
    return [...byId.values()];
  }, [shapes, blueprint?.ornateShapes]);

  const { assetShapes, timeseriesShapes, otherShapes } = useMemo(() => {
    const nonFile = uniqueShapes.filter((s) => !isFileUrlShape(s));
    const timeseriesShapes = nonFile.filter(
      (s) => isTimeSeriesChip(s.attrs) && s.attrs?.type !== "FILE_ANNOTATION"
    );
    const assetShapes = nonFile.filter(
      (s) =>
        Boolean(s.attrs?.coreAssetExternalId) &&
        !s.attrs?.coreTimeseriesExternalId &&
        s.attrs?.type !== "FILE_ANNOTATION"
    );
    const otherShapes = nonFile.filter(
      (s) => !s.attrs?.coreAssetExternalId && !isTimeSeriesChip(s.attrs)
    );
    return { assetShapes, timeseriesShapes, otherShapes };
  }, [uniqueShapes]);

  const hasAssetShapes = useMemo(
    () => uniqueShapes.some((s) => !!s.attrs?.coreAssetExternalId),
    [uniqueShapes]
  );

  const visibleAssetCount = useProgressiveListLength(assetsOpen, assetShapes.length);
  const visibleTimeseriesCount = useProgressiveListLength(timeseriesOpen, timeseriesShapes.length);
  const visibleOtherCount = useProgressiveListLength(shapesOpen, otherShapes.length);
  const visibleDocumentCount = useProgressiveListLength(
    documentsMountReady,
    filesInBlueprint.length,
    4
  );

  return (
    <SearchNavigatorWrapper>
      {/*
       * Local CogsMenuContext boundary: every Menu.Item in DocumentCollapse, Collapse,
       * AssetSelector, TimeseriesSelector, and ShapeSelector subscribes to the nearest
       * CogsMenuContext.Provider. Without this wrapper they join the Fusion Shell navigation's
       * root context — any hover/focus update on our items triggers a re-render of the entire
       * navigation menu tree (~355ms freeze). display:contents makes the div invisible to
       * layout while still providing the context.
       */}
      <Menu style={{ display: "contents" }}>
        <Collapsible
          open={documentsOpen}
          onOpenChange={(open) => {
            handleSectionOpenChange(open, setDocumentsOpen);
          }}
          className="flex shrink-0 flex-col border-b border-gray-100"
        >
          {/* The add button sits next to the trigger, not inside it (no button in a button). */}
          <div className={sectionHeaderRowClass}>
            <CollapsibleTrigger className={cn(subsectionTriggerClass, "group")} type="button">
              <TriggerLabelWrapper>
                <IconChevronRight
                  className={cn(
                    "size-3.5 shrink-0 text-gray-500 transition-transform",
                    documentsOpen && "rotate-90"
                  )}
                  aria-hidden
                />
                Documents
              </TriggerLabelWrapper>
            </CollapsibleTrigger>
            {onOpenPopulateDocuments && (
              <TriggerActionsWrapper>
                <Tooltip content="Add documents">
                  <Button
                    type="ghost"
                    size="small"
                    onClick={onOpenPopulateDocuments}
                    style={{ padding: "4px 6px" }}
                    aria-label="Add documents"
                  >
                    <Icon type="Add" />
                  </Button>
                </Tooltip>
              </TriggerActionsWrapper>
            )}
          </div>
          <CollapsibleContent className="data-[state=closed]:hidden">
            {documentsMountReady ? (
              <NavigatorSectionList>
                <EmptyState
                  visible={filesInBlueprint.length === 0}
                  message="No documents in blueprint"
                  icon="Document"
                />
                {filesInBlueprint.slice(0, visibleDocumentCount).map((file) => (
                  <DocumentCollapse
                    key={`document-collapse-${file.shapeId}`}
                    file={file}
                    onExistingAssetClicked={onExistingAssetClicked}
                    onExistingFileClicked={onExistingFileClicked}
                    annotationLabels={annotationLabels}
                    annotationLabelById={annotationLabelById}
                    linkedFileAnnotationShapes={file.linkedFileAnnotationShapes}
                  />
                ))}
              </NavigatorSectionList>
            ) : null}
          </CollapsibleContent>
        </Collapsible>

        <Collapsible
          open={assetsOpen}
          onOpenChange={(open) => {
            handleSectionOpenChange(open, setAssetsOpen);
          }}
          className="flex shrink-0 flex-col border-b border-gray-100"
        >
          <CollapsibleTrigger
            className={cn(subsectionTriggerClass, "group bg-white hover:bg-gray-50")}
            type="button"
          >
            <TriggerLabelWrapper>
              <IconChevronRight
                className={cn(
                  "size-3.5 shrink-0 text-gray-500 transition-transform",
                  assetsOpen && "rotate-90"
                )}
                aria-hidden
              />
              Assets
            </TriggerLabelWrapper>
          </CollapsibleTrigger>
          <CollapsibleContent className="data-[state=closed]:hidden">
            {assetsOpen ? (
              <NavigatorSectionList>
                <EmptyState
                  visible={assetShapes.length === 0}
                  message="No shapes linked to assets"
                  icon="Assets"
                />
                {assetShapes.slice(0, visibleAssetCount).map((shape) => (
                  <AssetSelector
                    key={`shape-selector-asset-${shape.attrs.id}`}
                    shape={shape}
                    onShapeClicked={onShapeClicked}
                    shapeAsset={undefined}
                  />
                ))}
              </NavigatorSectionList>
            ) : null}
          </CollapsibleContent>
        </Collapsible>

        <Collapsible
          open={timeseriesOpen}
          onOpenChange={(open) => {
            handleSectionOpenChange(open, setTimeseriesOpen);
          }}
          className="flex shrink-0 flex-col border-b border-gray-100"
        >
          <div className={sectionHeaderRowClass}>
            <CollapsibleTrigger className={cn(subsectionTriggerClass, "group")} type="button">
              <TriggerLabelWrapper>
                <IconChevronRight
                  className={cn(
                    "size-3.5 shrink-0 text-gray-500 transition-transform",
                    timeseriesOpen && "rotate-90"
                  )}
                  aria-hidden
                />
                {TIME_SERIES_LABEL_TITLE}
              </TriggerLabelWrapper>
            </CollapsibleTrigger>
            {onOpenPopulateTimeSeries && (
              <TriggerActionsWrapper>
                <Tooltip
                  content={
                    hasAssetShapes
                      ? `Add ${TIME_SERIES_LABEL_INLINE} to ${BLUEPRINT_LABEL.toLowerCase()}`
                      : "Add asset shapes to the blueprint first"
                  }
                >
                  <Button
                    type="ghost"
                    size="small"
                    disabled={!hasAssetShapes}
                    onClick={onOpenPopulateTimeSeries}
                    style={{ padding: "4px 6px" }}
                    aria-label={`Add ${TIME_SERIES_LABEL_INLINE}`}
                  >
                    <Icon type="Add" />
                  </Button>
                </Tooltip>
              </TriggerActionsWrapper>
            )}
          </div>
          <CollapsibleContent className="data-[state=closed]:hidden">
            {timeseriesOpen ? (
              <NavigatorSectionList>
                <EmptyState
                  visible={timeseriesShapes.length === 0}
                  message={`No shapes linked to ${TIME_SERIES_LABEL_INLINE}`}
                  icon="Timeseries"
                />
                {timeseriesShapes.slice(0, visibleTimeseriesCount).map((shape) => (
                  <TimeseriesSelector
                    key={`shape-selector-ts-${shape.attrs.id}`}
                    shape={shape}
                    onShapeClicked={onShapeClicked}
                    shapeAsset={undefined}
                  />
                ))}
              </NavigatorSectionList>
            ) : null}
          </CollapsibleContent>
        </Collapsible>

        {otherShapes.length > 0 ? (
          <Collapsible
            open={shapesOpen}
            onOpenChange={(open) => {
              handleSectionOpenChange(open, setShapesOpen);
            }}
            className="flex min-h-0 flex-1 flex-col"
          >
            <CollapsibleTrigger
              className={cn(subsectionTriggerClass, "group bg-white hover:bg-gray-50")}
              type="button"
            >
              <TriggerLabelWrapper>
                <IconChevronRight
                  className={cn(
                    "size-3.5 shrink-0 text-gray-500 transition-transform",
                    shapesOpen && "rotate-90"
                  )}
                  aria-hidden
                />
                Shapes
              </TriggerLabelWrapper>
            </CollapsibleTrigger>
            <CollapsibleContent className="min-h-0 flex-1 data-[state=closed]:hidden">
              {shapesOpen ? (
                <NavigatorSectionList>
                  {otherShapes.slice(0, visibleOtherCount).map((shape) => (
                    <ShapeSelector
                      key={`shape-selector-other-${shape.attrs.id}`}
                      shape={shape}
                      onShapeClicked={onShapeClicked}
                      shapeAsset={undefined}
                    />
                  ))}
                </NavigatorSectionList>
              ) : null}
            </CollapsibleContent>
          </Collapsible>
        ) : null}
      </Menu>
    </SearchNavigatorWrapper>
  );
};
