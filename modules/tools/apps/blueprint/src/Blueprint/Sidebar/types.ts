import type { Asset, FileInfo } from "@cognite/sdk";
import type { Shape } from "konva/lib/Shape";

import type { PinnedAssetCard, PinnedTimeSeriesCard } from "@/Blueprint/state";
import type { BlueprintUpdates } from "@/Blueprint/updates/useBlueprintUpdates";

export type ActiveSidebarTab = "Inspector" | "Rules";

export type SidebarProps = {
  shapes: Shape[];
  externalId: string;
  onAddFile: (file: FileInfo) => void;
  canAddDocuments?: boolean;
  onExistingFileClicked: (fileReference: string | number) => void;
  onExistingAssetClicked: (asset: Asset) => void;
  onShapeClicked: (shapeId: string) => void;
  onOpenPopulateTimeSeries?: () => void;
  onOpenPopulateDocuments?: () => void;
  onOpenAssetCard?: (card: PinnedAssetCard) => void;
  onOpenTimeSeriesCard?: (card: PinnedTimeSeriesCard) => void;
  onHide?: () => void;
  /** The blueprint's updates from CDF; editors only. Without it there is no Updates tab. */
  updates?: BlueprintUpdates;
  /** False while the sidebar is hidden: the Updates tab isn't showing then. */
  isVisible?: boolean;
};

export type SidebarContentProps = Pick<
  SidebarProps,
  | "shapes"
  | "externalId"
  | "onAddFile"
  | "canAddDocuments"
  | "onExistingAssetClicked"
  | "onExistingFileClicked"
  | "onShapeClicked"
  | "onOpenPopulateTimeSeries"
  | "onOpenPopulateDocuments"
  | "onOpenAssetCard"
  | "onOpenTimeSeriesCard"
  | "onHide"
  | "updates"
  | "isVisible"
>;
