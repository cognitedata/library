import { BlueprintDMSService } from "@/Blueprint/service/blueprint-dms.service";
import type { BlueprintDefinition, RuleGroup } from "@/Blueprint/typings";
import type { CogniteOrnate, OrnateFileAnnotation } from "@/ornate";
import { FileURL, Rect, getAnnotationsFromCDF, getFileFromCDF } from "@/ornate";
import { HISTORY_LABELS } from "@/ornate/history/labels";
import { reportLockedAttempt } from "@/ornate/lock/frozen";
import { useCogniteSdk } from "@cognite/app-sdk/react";
import type { FileInfo } from "@cognite/sdk";
import type Konva from "konva";
import type { MutableRefObject } from "react";
import { useCallback, useMemo, useRef } from "react";
import { useRecoilCallback, useRecoilState } from "recoil";
import { v4 as uuid } from "uuid";

import { diagramAnnotationTriplet } from "@/Blueprint/service/app-settings.service";
import { activeBlueprintAnnotationLabelsAtom, activeBlueprintAtom } from "@/Blueprint/state";
import {
  ANNOTATION_DEFAULT_CORNER_RADIUS,
  ANNOTATION_DEFAULT_FILL,
  ANNOTATION_DEFAULT_STROKE_WIDTH,
  addAnnotationShapesInChunks,
  allocateDiagramLinkedShapeId,
  annotationHasDrawableLink,
  annotationPassesFilters,
  annotationStrokeStyle,
  configureDefaultDiagramAnnotationMarker,
  diagramAnnotationPreviewBoundsOnMainLayer,
  findKonvaNodeById,
  getSuppressedDiagramAnnotationIdsForFile,
  isDiagramAnnotationSuppressed,
  stampAnnotationLinkAttrs,
} from "@/Blueprint/utils/annotation-canvas";
import {
  getBulkRuleGroupIds,
  resolveAnnotationInheritanceRuleIds,
} from "@/Blueprint/utils/getBulkRuleGroupIds";
import { calculateNonOverlappingPosition } from "@/Blueprint/utils/position-calculator";
import { useAppConfig } from "@/contexts/AppConfigContext";
import { BLUEPRINT_SPACE } from "@/utils/cdf/blueprint-views";
import { getCogniteFileView } from "@/utils/cdf/cdm-views";
import { createLogger } from "@/utils/logger";

const log = createLogger("useBlueprint");

/** Max background files (FILE_URL shapes) allowed on the canvas when adding via `addFile`. */
export const MAX_BACKGROUND_FILES = 10;

export const PAGE_LIMIT_EXCEEDED_ERROR = "PAGE_LIMIT_EXCEEDED";

export function countFileUrlShapesOnExport(
  shapes: ReturnType<CogniteOrnate["export"]> | undefined
): number {
  return (shapes ?? []).filter((s) => s.attrs?.type === "FILE_URL").length;
}

export type AddFileResult = { success: boolean; error?: string; shapeId?: string };

const useBlueprint = (
  ornateViewer?: MutableRefObject<CogniteOrnate | undefined>,
  options?: { isCanvasContentReady?: () => boolean }
) => {
  const client = useCogniteSdk();
  const { config: appDmConfig } = useAppConfig();
  const diagramViews = useMemo(() => diagramAnnotationTriplet(appDmConfig), [appDmConfig]);
  const [annotationLabels, setAnnotationLabels] = useRecoilState(
    activeBlueprintAnnotationLabelsAtom
  );
  const [blueprint, setBlueprint] = useRecoilState(activeBlueprintAtom);
  const blueprintRef = useRef(blueprint);
  blueprintRef.current = blueprint;
  const addFileChainRef = useRef<Promise<unknown>>(Promise.resolve());

  const handleAnnotationClick = useCallback(
    async (nextAnnotation: OrnateFileAnnotation, shape: Konva.Rect) => {
      if (ornateViewer?.current?.readOnly) {
        return;
      }
      if (!annotationHasDrawableLink(nextAnnotation)) {
        return;
      }

      const fileId = shape.getAttr("groupId") as string | undefined;
      const primaryExists = !!ornateViewer?.current?.stage?.findOne(`#${nextAnnotation.id}-shape`);
      const canonicalExists =
        !!fileId &&
        !!ornateViewer?.current?.stage?.findOne(`#${nextAnnotation.id}-shape-${fileId}`);
      if (primaryExists || canonicalExists) {
        return;
      }
      const viewer = ornateViewer?.current;
      if (viewer && fileId && viewer.stage.findOne(`#${fileId}`)?.attrs.locked === true) {
        reportLockedAttempt(viewer);
        return;
      }

      const bounds = diagramAnnotationPreviewBoundsOnMainLayer(
        shape,
        ornateViewer?.current?.layers.main
      );

      const { stroke, dash } = annotationStrokeStyle(nextAnnotation);

      const nextShape = new Rect({
        id: `${nextAnnotation.id}-shape`,
        x: bounds.x,
        y: bounds.y,
        width: bounds.width,
        height: bounds.height,
        ...ornateViewer?.current?.style,
        fill: ANNOTATION_DEFAULT_FILL,
        stroke,
        dash,
        strokeWidth: ANNOTATION_DEFAULT_STROKE_WIDTH,
        cornerRadius: ANNOTATION_DEFAULT_CORNER_RADIUS,
        userGenerated: true,
        name: "drawing",
      });

      stampAnnotationLinkAttrs(nextShape.shape, nextAnnotation);
      ornateViewer?.current?.addShape([nextShape]);
      ornateViewer?.current?.history.commit(HISTORY_LABELS.addAnnotation);
    },
    [ornateViewer]
  );
  const addFile = async (
    file: FileInfo,
    addOptions?: { zoomOnLoad?: boolean }
  ): Promise<AddFileResult> => {
    const zoomOnLoad = addOptions?.zoomOnLoad !== false;
    const run = async (): Promise<AddFileResult> => {
      if (!options?.isCanvasContentReady?.()) {
        const error =
          "Blueprint is still loading. Wait for it to finish loading before adding files.";
        log.warn("[useBlueprint]", error);
        return { success: false, error };
      }
      if (!ornateViewer?.current) {
        const error = "Blueprint not ready. Please try again.";
        log.error("[useBlueprint]", error);
        return { success: false, error };
      }

      const exportedShapes = ornateViewer.current.export() || [];
      if (countFileUrlShapesOnExport(exportedShapes) >= MAX_BACKGROUND_FILES) {
        return { success: false, error: PAGE_LIMIT_EXCEEDED_ERROR };
      }

      try {
        const shapeId = uuid();

        // Extract instance metadata from FileInfo.metadata or fall back to defaults
        const instanceSpace = file.metadata?.instanceSpace || BLUEPRINT_SPACE;
        const viewSpace = file.metadata?.viewSpace || getCogniteFileView().space;
        const viewExternalId = file.metadata?.viewExternalId || getCogniteFileView().externalId;
        const viewVersion = file.metadata?.viewVersion || getCogniteFileView().version;

        // Calculate a non-overlapping position for the new file
        // Get current shapes directly from the canvas to ensure we have the most up-to-date state
        const currentShapes = exportedShapes;
        const position = calculateNonOverlappingPosition(currentShapes, 800, 600);

        const fileReference = {
          externalId: file.externalId!,
          space: instanceSpace,
          view: {
            space: viewSpace,
            externalId: viewExternalId,
            version: viewVersion,
          },
          id: file.id ? String(file.id) : undefined,
          resourceType: "file" as const,
        };

        const fileURLShape = new FileURL({
          x: position.x,
          y: position.y,
          fill: "red",
          id: shapeId,
          mimeType: file.mimeType,
          fileReference,
          fileName: file.name,
          // Store fileReference in attrs so it persists through export/import
          attrs: {
            fileReference,
          },
          getURLFunc: getFileFromCDF(client),
          onLoadListeners: [
            (fileURLShape) => {
              // Undone before it finished loading: nothing to zoom to or save.
              if (!fileURLShape.shape.getLayer()) return;
              if (zoomOnLoad) ornateViewer?.current?.zoomToID(fileURLShape.shape.id());
              ornateViewer?.current?.emitSaveEvent();
            },
          ],
          onErrorListeners: [
            (_fileURLShape, _error) => {
              // Remove the shape from the canvas
              if (ornateViewer?.current) {
                const mainLayer = ornateViewer.current.layers?.main;
                if (mainLayer) {
                  const konvaShape = mainLayer.findOne(`#${shapeId}`);
                  if (konvaShape) {
                    konvaShape.destroy();
                    mainLayer.draw();
                  }
                }

                // Update blueprint to remove the failed shape
                const exportedOrnateShapes = ornateViewer.current.export();
                if (exportedOrnateShapes !== undefined && blueprint) {
                  setBlueprint({
                    ...blueprint,
                    ornateShapes: exportedOrnateShapes,
                  });
                }
              }
            },
          ],
          getAnnotationsFunc: getAnnotationsFromCDF(client, diagramViews),
          onAnnotationsLoad: (nextAnnotations, annotationShapes) => {
            // The document was removed (undo) while its annotations loaded: add nothing.
            if (!fileURLShape.shape.getLayer()) return;
            setAnnotationLabels((current) => [...(current || []), ...nextAnnotations]);

            const fileId = fileURLShape?.config?.id;
            const suppressedForFile = fileId
              ? getSuppressedDiagramAnnotationIdsForFile(
                  blueprintRef.current,
                  fileId,
                  ornateViewer?.current?.stage
                )
              : new Set<string>();

            const shapesToAdd: Rect[] = [];
            const previews: Konva.Node[] = [];
            const adoptedExisting: Konva.Node[] = [];
            nextAnnotations.forEach((annotation, i) => {
              if (isDiagramAnnotationSuppressed(suppressedForFile, String(annotation.id), fileId)) {
                return;
              }
              if (!annotationPassesFilters(annotation)) return;

              const parentId = fileId;
              const annotationPage = Number(annotation.metadata?.page) || 1;
              const { shapeId: allocatedRectId, skip } = allocateDiagramLinkedShapeId(
                ornateViewer?.current?.stage,
                String(annotation.id),
                parentId,
                annotationPage
              );
              if (skip) {
                const stage = ornateViewer?.current?.stage;
                const existing = stage ? findKonvaNodeById(stage, allocatedRectId) : undefined;
                if (existing) {
                  stampAnnotationLinkAttrs(existing, annotation);
                  configureDefaultDiagramAnnotationMarker(existing, stage, annotation);
                  adoptedExisting.push(existing);
                }
                return;
              }

              const konvaShape = annotationShapes[i];
              if (!konvaShape) return;

              const bounds = diagramAnnotationPreviewBoundsOnMainLayer(
                konvaShape,
                ornateViewer?.current?.layers.main
              );

              const { stroke, dash } = annotationStrokeStyle(annotation);

              const newShape = new Rect({
                id: allocatedRectId,
                x: bounds.x,
                y: bounds.y,
                width: bounds.width,
                height: bounds.height,
                fill: ANNOTATION_DEFAULT_FILL,
                stroke,
                dash,
                strokeWidth: ANNOTATION_DEFAULT_STROKE_WIDTH,
                cornerRadius: ANNOTATION_DEFAULT_CORNER_RADIUS,
                userGenerated: true,
                name: "drawing",
              });
              stampAnnotationLinkAttrs(newShape.shape, annotation);
              if (fileId) {
                newShape.shape.setAttr("parentFileId", fileId);
              }
              newShape.shape.setAttr("pageNumber", annotationPage);
              configureDefaultDiagramAnnotationMarker(
                newShape.shape,
                ornateViewer?.current?.stage,
                annotation
              );
              shapesToAdd.push(newShape);
              previews.push(konvaShape);
            });

            if (adoptedExisting.length > 0) {
              ornateViewer?.current?.history?.adoptSystemNodes(adoptedExisting);
            }

            if (shapesToAdd.length > 0) {
              const parentFileKey = shapeId;
              setBlueprint((prev) => {
                if (!prev) return prev;
                const parentRules = resolveAnnotationInheritanceRuleIds(
                  prev,
                  parentFileKey,
                  fileId
                );
                if (!parentRules.length) return prev;
                const inherited: Record<string, string[]> = {};
                for (const s of shapesToAdd) {
                  const sid = s.shape.id();
                  if (sid && !prev.shapeRuleGroups?.[sid]?.length) {
                    inherited[sid] = [...parentRules];
                  }
                }
                if (!Object.keys(inherited).length) return prev;
                return {
                  ...prev,
                  shapeRuleGroups: {
                    ...prev.shapeRuleGroups,
                    ...inherited,
                  },
                };
              });
              const viewer = ornateViewer?.current;
              if (viewer) {
                addAnnotationShapesInChunks(viewer, shapesToAdd, previews, fileId, () => {
                  viewer.emitSaveEvent();
                });
              }
            }
          },
          onAnnotationClick: (nextAnnotation, shape) => {
            handleAnnotationClick(nextAnnotation, shape);
          },
        });

        ornateViewer.current.addShape([fileURLShape]);
        ornateViewer.current.history.commit(HISTORY_LABELS.addDocument);

        const exportedOrnateShapes = ornateViewer.current.export();

        if (exportedOrnateShapes !== undefined) {
          const fileExternalId = file.externalId!;
          const newNonPdfFile = {
            x: position.x,
            y: position.y,
            fileId: typeof file.id === "number" ? file.id : 0,
            fileExternalId,
          };
          setBlueprint((prev) => {
            if (!prev) return prev;
            const bulkIds = getBulkRuleGroupIds({
              ...prev,
              ornateShapes: exportedOrnateShapes,
            });
            const nonPDFFiles = [...(prev.nonPDFFiles ?? [])];
            if (!nonPDFFiles.some((f) => f.fileExternalId === fileExternalId)) {
              nonPDFFiles.push(newNonPdfFile);
            }
            if (bulkIds.length === 0) {
              return {
                ...prev,
                ornateShapes: exportedOrnateShapes,
                nonPDFFiles,
              };
            }
            const existing = prev.shapeRuleGroups?.[shapeId] ?? [];
            return {
              ...prev,
              ornateShapes: exportedOrnateShapes,
              nonPDFFiles,
              shapeRuleGroups: {
                ...prev.shapeRuleGroups,
                [shapeId]: [...new Set([...existing, ...bulkIds])],
              },
            };
          });
        }

        return { success: true, shapeId };
      } catch (error) {
        const errorMessage = error instanceof Error ? error.message : "Failed to add file";
        log.error("[useBlueprint] Error adding file:", error);
        return { success: false, error: errorMessage };
      }
    };

    const next = addFileChainRef.current.then(run, run);
    addFileChainRef.current = next.catch(() => {});
    return next;
  };

  /**
   * Merge newly-created rule groups into the active blueprint and optionally
   * persist them as global (library) entries in DMS.
   *
   * @returns The merged blueprint after Recoil commit, or `null` if there was no active blueprint.
   */
  const addRuleGroupsFromImport = useRecoilCallback(
    ({ set }) =>
      async (
        groups: RuleGroup[],
        shapeAssignments: Record<string, string[]>,
        saveToLibrary: boolean
      ): Promise<BlueprintDefinition | null> => {
        if (saveToLibrary && client) {
          await Promise.all(groups.map((g) => BlueprintDMSService.saveGlobalRuleGroup(client, g)));
        }

        let merged: BlueprintDefinition | null = null;
        set(activeBlueprintAtom, (prev) => {
          if (!prev) return prev;

          const existingIds = new Set((prev.ruleGroups ?? []).map((g) => g.id));
          const newGroups = groups.filter((g) => !existingIds.has(g.id));

          const mergedShapeRuleGroups: Record<string, string[]> = {
            ...prev.shapeRuleGroups,
          };
          for (const [shapeId, groupIds] of Object.entries(shapeAssignments)) {
            const existing = mergedShapeRuleGroups[shapeId] ?? [];
            mergedShapeRuleGroups[shapeId] = [
              ...existing,
              ...groupIds.filter((id) => !existing.includes(id)),
            ];
          }

          merged = {
            ...prev,
            ruleGroups: [...(prev.ruleGroups ?? []), ...newGroups],
            shapeRuleGroups: mergedShapeRuleGroups,
          };
          return merged;
        });
        return merged;
      },
    [client]
  );

  return {
    addFile,
    annotationLabels,
    setAnnotationLabels,
    handleAnnotationClick,
    addRuleGroupsFromImport,
  };
};

export default useBlueprint;
