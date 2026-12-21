import { Collapse } from "@/Blueprint/Collapse";
import { Flex, Icon } from "@cognite/cogs.js";
import type { Asset } from "@cognite/sdk";
import type { ShapeConfig } from "konva/lib/Shape";

import { truncate } from "@/Blueprint/utils/truncate";
import { truthy } from "@/Blueprint/utils/typeUtils";

import { NavigatorListItem } from "./NavigatorListItem";
import type { DocumentCollapseProps } from "./types";

const TRUNCATE_AMOUNT = 32;
const ICON_MUTED = "var(--cogs-text-icon--muted, #6b7280)";

function documentNavigatorLabel(file: DocumentCollapseProps["file"]): string {
  const base = file.fileName ?? "Document";
  if (file.showPageSuffix) {
    return `${base} · Page ${file.page}`;
  }
  return base;
}

export const DocumentCollapse = ({
  file,
  annotationLabels,
  annotationLabelById,
  linkedFileAnnotationShapes,
  assets,
  assetsByExternalId,
  onExistingFileClicked,
  onExistingAssetClicked,
}: DocumentCollapseProps) => {
  const navLabel = documentNavigatorLabel(file);
  const resolveAnnotationLabel = (shapeId: string) =>
    annotationLabelById?.get(shapeId) ?? annotationLabels.find(({ id }) => id === shapeId);
  const resolveAsset = (assetExternalId: string | undefined) => {
    if (assetExternalId == null || assetExternalId.length === 0) return undefined;
    return (
      assetsByExternalId?.get(assetExternalId) ??
      assets?.find(({ externalId }) => externalId === assetExternalId)
    );
  };
  return (
    <Collapse
      shouldHideCollapseIcon={linkedFileAnnotationShapes.length === 0}
      key={`collapse-${file.shapeId}`}
      onClick={() => onExistingFileClicked(file.shapeId)}
      header={
        <Flex
          justifyContent="flex-start"
          className="w-full min-w-0 items-center !justify-start gap-2 [&_.cogs-icon]:shrink-0"
        >
          <Icon type="Document" size={16} style={{ color: ICON_MUTED, flexShrink: 0 }} />
          <span title={navLabel} className="min-w-0 flex-1 truncate text-sm leading-5 font-normal">
            {truncate(navLabel, TRUNCATE_AMOUNT)}
          </span>
        </Flex>
      }
    >
      {linkedFileAnnotationShapes
        .map((shape: ShapeConfig) => {
          // First, find the annotation label in blueprint that matches the child node of the file
          const annotationLabel = resolveAnnotationLabel(String(shape.attrs.id));
          const linkedAssetExternalId =
            annotationLabel?.metadata?.assetExternalId ??
            (typeof shape.attrs?.coreAssetExternalId === "string"
              ? shape.attrs.coreAssetExternalId
              : undefined);
          const asset = resolveAsset(linkedAssetExternalId);
          const shapeAssetName =
            typeof shape.attrs?.coreAssetName === "string" ? shape.attrs.coreAssetName : undefined;
          const displayAsset: Asset | undefined =
            asset ??
            (linkedAssetExternalId && shapeAssetName
              ? ({
                  id: 0,
                  externalId: linkedAssetExternalId,
                  name: shapeAssetName,
                  createdTime: new Date(),
                  lastUpdatedTime: new Date(),
                } as Asset)
              : undefined);
          const label =
            linkedAssetExternalId != null
              ? `Asset unavailable (${linkedAssetExternalId})`
              : "Linked asset unavailable";
          if (displayAsset === undefined) {
            return (
              <NavigatorListItem
                key={`collapse-item-${file.shapeId}-${shape.attrs.id}-placeholder`}
                disabled
                indent={32}
                label={truncate(label, TRUNCATE_AMOUNT) ?? label}
                icon={<Icon type="Assets" size={16} style={{ color: ICON_MUTED, flexShrink: 0 }} />}
              />
            );
          }
          return (
            <NavigatorListItem
              key={`collapse-item-${file.shapeId}-${shape.attrs.id}`}
              indent={32}
              label={truncate(displayAsset.name, TRUNCATE_AMOUNT) ?? displayAsset.name}
              icon={<Icon type="Assets" size={16} style={{ color: ICON_MUTED, flexShrink: 0 }} />}
              onClick={() => onExistingAssetClicked(displayAsset)}
            />
          );
        })
        .filter(truthy)}
    </Collapse>
  );
};
