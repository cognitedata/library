import { BaseRuleControl } from "@/Blueprint/Blueprint/RuleControl/RuleControl";
import { canvasRuleGroupResultsAtom, latestRuleEvaluationAtom } from "@/Blueprint/Blueprint/state";
import {
  CardFieldPicker,
  CardFieldPickerToggle,
} from "@/Blueprint/components/CardFieldPicker/CardFieldPicker";
import { ShapeLinkPanel } from "@/Blueprint/components/ShapeLinkPanel/ShapeLinkPanel";
import { SELECTED_TEXT_NATIVE_SELECT_PROPS } from "@/Blueprint/components/cardNativeSelect";
import { useCanEditBlueprint } from "@/Blueprint/hooks/useCanEditBlueprint";
import { useCardFieldPreferences } from "@/Blueprint/hooks/useCardFieldPreferences";
import { useRelationPropertiesQuery } from "@/Blueprint/hooks/useQuery/useRelationPropertiesQuery";
import { useBlueprintContext } from "@/Blueprint/providers/BlueprintContextProvider";
import { useServiceContext } from "@/Blueprint/providers/ServiceProvider";
import {
  resolveFileInspectorFields,
  resolvedAppView,
} from "@/Blueprint/service/app-settings.service";
import { activeBlueprintAtom } from "@/Blueprint/state";
import type { BlueprintDefinition, RuleOutput } from "@/Blueprint/typings/index";
import {
  EMPTY_CARD_FIELD_VALUE,
  formatCardFieldValue,
  labelForCardFieldKey,
} from "@/Blueprint/utils/card-field-display";
import {
  buildViewCardFieldStorageKey,
  unionCardFieldKeys,
} from "@/Blueprint/utils/card-field-storage";
import { getShapeFileOverlap } from "@/Blueprint/utils/getShapeFileOverlap";
import {
  expandRuleEvalShapeKeyCandidates,
  findLatestEvalOutputs,
  lookupRuleGroupResultsMerged,
  ruleUiShapeKeyFromGroups,
} from "@/Blueprint/utils/rule-shape-keys";
import {
  filterAssetInspectorRuleGroupIds,
  filterTsInspectorRuleGroupIds,
  resolveTsDisplayRuleGroupIds,
} from "@/Blueprint/utils/rule-thresholds";
import { useAppConfig } from "@/contexts/AppConfigContext";
import type { OrnateShapeConfig } from "@/ornate/shapes";
import { selectedShapesAtom } from "@/ornate/state";
import { retrieveFile } from "@/utils/cdf/cdm-helpers";
import type { CogniteFileInstance } from "@/utils/cdf/cdm-types";
import { getCdmSpace } from "@/utils/cdf/cdm-views";
import { Button, Flex, Icon, Overline } from "@cognite/cogs.js";
import type { Node } from "konva/lib/Node";
import type { Node as KonvaNode } from "konva/lib/Node";
import { useEffect, useMemo, useState } from "react";
import { useRecoilValue } from "recoil";

import { AttachmentSelector } from "./AttachmentSelector";
import { InspectorHeading } from "./InspectorHeading";
import { describeAttached, describeSelection, summarizeSelection } from "./selection-summary";

function shapeRuleGroupIdsForInspector(
  shapeRuleGroups: BlueprintDefinition["shapeRuleGroups"] | undefined,
  node: KonvaNode,
  evalResults?: Record<string, RuleOutput[]>
): string[] {
  const keys = expandRuleEvalShapeKeyCandidates(node, shapeRuleGroups, evalResults);
  const ids = new Set<string>();
  for (const key of keys) {
    for (const id of shapeRuleGroups?.[key] ?? []) ids.add(id);
  }
  return [...ids];
}

type InspectorProps = {
  onShapeClicked: (shapeId: string) => void;
};

export const Inspector = ({ onShapeClicked }: InspectorProps) => {
  const { ornateViewer } = useBlueprintContext();
  const { client } = useServiceContext();
  const { config, isLoading: isConfigLoading } = useAppConfig();
  const nodes = useRecoilValue(selectedShapesAtom);
  const latestRuleEvaluation = useRecoilValue(latestRuleEvaluationAtom);
  const canvasRuleGroupResults = useRecoilValue(canvasRuleGroupResultsAtom);
  const blueprint = useRecoilValue(activeBlueprintAtom);
  const canEdit = useCanEditBlueprint(blueprint);
  const [cogniteFile, setCogniteFile] = useState<CogniteFileInstance | null | undefined>(undefined);
  const [fileLoading, setFileLoading] = useState(false);
  const [fileLoadError, setFileLoadError] = useState<string | null>(null);

  const firstNode = nodes[0];
  const attrs = firstNode?.attrs;
  const isFileUrl = attrs?.type === "FILE_URL";
  const fileRef = attrs?.fileReference as { externalId?: string; space?: string } | undefined;

  const fileView = useMemo(() => resolvedAppView(config, "File"), [config]);
  const instanceSpace =
    String(fileRef?.space ?? "").trim() || (fileView.space as string) || getCdmSpace();
  const fileFieldStorageKey = useMemo(
    () => buildViewCardFieldStorageKey("file-inspector-fields", fileView),
    [fileView]
  );
  const filePropsQuery = useRelationPropertiesQuery(
    fileView.space,
    fileView.externalId,
    fileView.version
  );
  const fileProps = filePropsQuery.isError ? [] : (filePropsQuery.data ?? []);
  const fileRecordForFields = cogniteFile as Record<string, unknown> | null | undefined;
  const fileAvailableFieldKeys = useMemo(
    () =>
      unionCardFieldKeys(
        fileProps.map((p) => p.identifier),
        fileRecordForFields
      ),
    [fileProps, fileRecordForFields]
  );
  const fileFieldLabelByKey = useMemo(() => {
    const labels = new Map<string, string>();
    for (const prop of fileProps) {
      if (prop.dmDisplayName) labels.set(prop.identifier, prop.dmDisplayName);
    }
    return labels;
  }, [filePropsQuery.data]);
  const fileFieldLabel = (key: string) => labelForCardFieldKey(key, fileFieldLabelByKey.get(key));
  const fileInspectorDefaultFields = useMemo(() => resolveFileInspectorFields(config), [config]);
  const {
    visibleFields: fileInspectorFieldKeys,
    toggleField: toggleFileInspectorField,
    isToggleBlocked: isFileInspectorToggleBlocked,
    showPicker: showFileInspectorPicker,
    setShowPicker: setShowFileInspectorPicker,
  } = useCardFieldPreferences({
    storageKey: fileFieldStorageKey,
    defaultFields: fileInspectorDefaultFields,
    availableKeys: fileAvailableFieldKeys,
    availableLoaded: !filePropsQuery.isLoading,
    ready: !filePropsQuery.isLoading && !isConfigLoading,
  });

  useEffect(() => {
    if (!isFileUrl || !client || !fileRef?.externalId) {
      setCogniteFile(undefined);
      setFileLoadError(null);
      setFileLoading(false);
      return;
    }
    let cancelled = false;
    setFileLoading(true);
    setFileLoadError(null);
    retrieveFile(client, String(fileRef.externalId), fileView, instanceSpace)
      .then((f) => {
        if (!cancelled) {
          setCogniteFile(f ?? null);
          if (!f) setFileLoadError("File not found");
        }
      })
      .catch((e: unknown) => {
        if (!cancelled) {
          setCogniteFile(null);
          setFileLoadError(e instanceof Error ? e.message : "Failed to load file");
        }
      })
      .finally(() => {
        if (!cancelled) setFileLoading(false);
      });
    return () => {
      cancelled = true;
    };
  }, [
    isFileUrl,
    client,
    fileRef?.externalId,
    fileView?.externalId,
    fileView?.version,
    fileView?.space,
    instanceSpace,
  ]);

  const shapeAssetName = nodes?.[0]?.attrs?.coreAssetExternalId
    ? nodes?.[0]?.attrs?.coreAssetName
    : undefined;
  const shapeTimeseriesName = nodes?.[0]?.attrs?.coreTimeseriesExternalId
    ? nodes?.[0]?.attrs?.coreTimeseriesName
    : undefined;
  const shapeLinkedName = shapeAssetName || shapeTimeseriesName;
  const isTimeseriesShape = Boolean(nodes?.[0]?.attrs?.coreTimeseriesExternalId);

  const existingNodesOfSameAsset = useMemo(() => {
    if (!nodes?.[0]?.attrs?.coreAssetExternalId || !blueprint) return [];
    const seen = new Set<string>();
    return blueprint.ornateShapes.filter((shape) => {
      if (shape.attrs.coreAssetExternalId !== nodes[0].attrs.coreAssetExternalId) return false;
      const id = String(shape.attrs.id ?? "");
      if (!id || seen.has(id)) return false;
      seen.add(id);
      return true;
    });
  }, [blueprint, nodes]);

  const { ruleShapeKey, ruleGroupIdsForControl, evalOutputsForShape } = useMemo(() => {
    const node = nodes[0];
    if (!node) {
      return {
        ruleShapeKey: "",
        ruleGroupIdsForControl: [] as string[],
        evalOutputsForShape: undefined as RuleOutput[] | undefined,
      };
    }
    const shapeKey = blueprint
      ? ruleUiShapeKeyFromGroups(blueprint.shapeRuleGroups, node)
      : String(node.id());
    if (!blueprint) {
      return {
        ruleShapeKey: shapeKey,
        ruleGroupIdsForControl: [] as string[],
        evalOutputsForShape: undefined,
      };
    }
    const keyCandidates = expandRuleEvalShapeKeyCandidates(
      node,
      blueprint.shapeRuleGroups,
      canvasRuleGroupResults
    );
    const evalOutputs =
      lookupRuleGroupResultsMerged(canvasRuleGroupResults, keyCandidates) ??
      findLatestEvalOutputs(latestRuleEvaluation, keyCandidates);
    const isTs = Boolean(node.getAttr("coreTimeseriesExternalId"));
    if (!isTs) {
      const candidateIds = shapeRuleGroupIdsForInspector(
        blueprint.shapeRuleGroups,
        node,
        canvasRuleGroupResults
      );
      const ruleGroupIdsForControl = filterAssetInspectorRuleGroupIds(
        blueprint,
        candidateIds,
        evalOutputs
      );
      return {
        ruleShapeKey: shapeKey,
        ruleGroupIdsForControl,
        evalOutputsForShape: evalOutputs,
      };
    }
    const tsExt = node.getAttr("coreTimeseriesExternalId");
    const tsCandidates = resolveTsDisplayRuleGroupIds(
      blueprint,
      shapeKey,
      tsExt ? String(tsExt) : null,
      evalOutputs
    );
    const displayIds = filterTsInspectorRuleGroupIds(
      blueprint,
      tsCandidates,
      tsExt ? String(tsExt) : null,
      evalOutputs
    );
    return {
      ruleShapeKey: shapeKey,
      ruleGroupIdsForControl: displayIds,
      evalOutputsForShape: evalOutputs,
    };
  }, [nodes, blueprint, latestRuleEvaluation, canvasRuleGroupResults]);

  const viewer = ornateViewer?.current;
  const selectionSummary = useMemo(() => summarizeSelection(viewer, nodes ?? []), [viewer, nodes]);

  if (!nodes || nodes.length === 0) {
    return null;
  }

  const renderSameAssetShapes = () => {
    if (existingNodesOfSameAsset.length <= 1) return null;
    return (
      <>
        <Flex
          alignItems="center"
          justifyContent="space-between"
          style={{ padding: "8px 16px", marginTop: 12 }}
        >
          <Overline level={2}>
            Located in blueprint {existingNodesOfSameAsset.length} times
          </Overline>
        </Flex>
        {existingNodesOfSameAsset.map((existingNode, i) => {
          const isActive = nodes.some((node) => node.attrs.id === existingNode.attrs.id);
          return (
            <button
              type="button"
              key={existingNode.attrs.id}
              className={`mb-2 flex w-full min-w-0 cursor-pointer items-center gap-3 rounded-md border-none p-3 text-left transition-colors duration-150 hover:bg-[#f3f4f6] ${
                isActive ? "bg-[#e0e7ff]" : "bg-[#f9fafb]"
              }`}
              onClick={() => {
                onShapeClicked(existingNode.attrs.id);
                const foundNode = ornateViewer?.current?.stage.findOne(`#${existingNode.attrs.id}`);
                if (foundNode?.attrs.id) {
                  ornateViewer?.current?.transformer.setSelectedNodes([
                    foundNode as Node<OrnateShapeConfig>,
                  ]);
                }
              }}
            >
              <Icon type="Document" />
              <div className="min-w-0 flex-1">
                <span className="block min-w-0 break-words [overflow-wrap:anywhere]">
                  {getShapeFileOverlap(existingNode.attrs.id, ornateViewer?.current)?.[0]?.attrs
                    ?.fileName || `Position ${i + 1}`}
                </span>
              </div>
            </button>
          );
        })}
      </>
    );
  };

  const displayFileName =
    (attrs?.fileName as string | undefined) ||
    (fileRef?.externalId != null ? String(fileRef.externalId) : "File");
  const mimeLabel =
    (cogniteFile?.mimeType as string | undefined) ||
    (attrs?.mimeType as string | undefined) ||
    undefined;

  const renderFileInspector = () => {
    const fileRecord = cogniteFile as Record<string, unknown> | null | undefined;
    return (
      <>
        <div style={{ padding: "8px 16px" }}>
          <Flex alignItems="flex-start" gap={12}>
            <Icon type="Document" style={{ marginTop: 4, flexShrink: 0 }} />
            <div style={{ minWidth: 0 }}>
              <div
                style={{
                  fontSize: "16px",
                  fontWeight: 600,
                  lineHeight: 1.3,
                  wordBreak: "break-word",
                }}
              >
                {displayFileName}
              </div>
              {mimeLabel ? (
                <div style={{ fontSize: 12, color: "#6b7280", marginTop: 4 }}>{mimeLabel}</div>
              ) : null}
            </div>
          </Flex>
        </div>

        <Flex
          alignItems="center"
          justifyContent="space-between"
          style={{ padding: "4px 16px", marginTop: 4 }}
        >
          <Overline level={2}>File details</Overline>
          <CardFieldPickerToggle
            onClick={() => setShowFileInspectorPicker(!showFileInspectorPicker)}
          />
        </Flex>
        {showFileInspectorPicker && (
          <CardFieldPicker
            availableKeys={fileAvailableFieldKeys}
            visibleKeys={fileInspectorFieldKeys}
            onToggle={toggleFileInspectorField}
            disabledReasonForKey={isFileInspectorToggleBlocked}
            onClose={() => setShowFileInspectorPicker(false)}
            labelForKey={fileFieldLabel}
          />
        )}
        <div style={{ padding: "0 16px 8px" }}>
          {fileLoading && (
            <p style={{ fontSize: 13, color: "#6b7280", margin: "4px 0" }}>Loading file…</p>
          )}
          {fileLoadError && !fileLoading && (
            <p style={{ fontSize: 13, color: "#dc2626", margin: "4px 0" }}>{fileLoadError}</p>
          )}
          {!fileLoading &&
            fileRecord &&
            fileInspectorFieldKeys.map((key) => (
              <div
                key={key}
                className="flex items-baseline justify-between gap-2 py-[3px] text-[13px]"
              >
                <span className="shrink-0 whitespace-nowrap text-[#6b7280]">
                  {fileFieldLabel(key)}
                </span>
                <span className="break-words text-right text-[#111827]">
                  {formatCardFieldValue(fileRecord[key]) ?? EMPTY_CARD_FIELD_VALUE}
                </span>
              </div>
            ))}
        </div>
      </>
    );
  };

  const ruleControl = (
    <BaseRuleControl
      shapeKey={ruleShapeKey}
      ruleGroups={blueprint?.ruleGroups}
      ruleBundles={blueprint?.ruleBundles}
      shapeRuleGroupIds={ruleGroupIdsForControl}
      evalOutputs={evalOutputsForShape}
      canEdit={canEdit}
    />
  );

  // The same panel as the selection toolbar's and the card header's Link button.
  const linkSection = (
    <ShapeLinkPanel
      ornate={viewer}
      nodes={nodes}
      canEdit={canEdit}
      heading={<InspectorHeading>Link</InspectorHeading>}
      className="px-4 py-2"
    />
  );

  const attachedLine =
    selectionSummary.sheets > 0 && selectionSummary.attached > 0 ? (
      <p className="m-0 px-4 pb-2 text-xs text-gray-600" data-testid="inspector-attached-items">
        {describeAttached(selectionSummary.attached)}
      </p>
    ) : null;

  const renderMultiSelection = () => (
    <>
      <div className="px-4 py-1">
        <div className="text-base font-semibold leading-snug">{nodes.length} items selected</div>
        <div className="mt-1 text-xs text-gray-600">{describeSelection(selectionSummary)}</div>
      </div>
      {attachedLine}
    </>
  );

  // Text selected here is the browser's: Cmd/Ctrl+C copies it, not the blueprint's shapes.
  return (
    <div
      {...SELECTED_TEXT_NATIVE_SELECT_PROPS}
      className="flex min-h-0 flex-1 select-text flex-col overflow-y-auto"
    >
      <Button
        type="ghost"
        className="mx-2 my-3 shrink-0 self-start font-medium"
        onClick={() => {
          ornateViewer?.current?.transformer.setSelectedNodes([]);
        }}
        icon="ChevronLeftSmall"
      >
        Back to navigation
      </Button>

      {nodes.length === 1 && isFileUrl ? (
        <>
          {renderFileInspector()}
          {attachedLine}
          {linkSection}
        </>
      ) : (
        <>
          {nodes.length > 1 ? (
            renderMultiSelection()
          ) : (
            <div className="px-4 py-1">
              <div className="break-words text-base font-semibold leading-snug">
                {shapeLinkedName || <i>Shape</i>}
              </div>
              {isTimeseriesShape && (
                <div className="mt-0.5 text-[11px] font-semibold uppercase tracking-wider text-[#2E6EA6]">
                  Time Series
                </div>
              )}
            </div>
          )}
          {linkSection}
          {nodes.length === 1 && ornateViewer?.current && (
            <AttachmentSelector ornate={ornateViewer.current} node={firstNode} canEdit={canEdit} />
          )}
          {ruleControl}
        </>
      )}

      {nodes.length === 1 && !isFileUrl && renderSameAssetShapes()}
    </div>
  );
};
