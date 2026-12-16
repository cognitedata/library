import type { OrnateFileAnnotation, OrnateShapeObject } from "@/ornate";
import type { Asset, FileInfo } from "@cognite/sdk";
import type { Shape } from "konva/lib/Shape";

export type NavigatorProps = {
  shapes: Shape[];
  externalId: string;
  onAddFile: (file: FileInfo) => void;
  canAddDocuments?: boolean;
  /** Pass the FILE_URL shape's canvas `id` (string) to zoom that card; pass CDF `file.id` (number) from search to zoom the first matching card. */
  onExistingFileClicked: (fileReference: string | number) => void;
  onExistingAssetClicked: (asset: Asset) => void;
  onShapeClicked: (shapeId: string) => void;
  /** Opens the Populate Timeseries modal */
  onOpenPopulateTimeSeries?: () => void;
  /** Opens the Populate Documents modal */
  onOpenPopulateDocuments?: () => void;
};

export type SelectorProps = Pick<
  NavigatorProps,
  | "shapes"
  | "onExistingAssetClicked"
  | "onExistingFileClicked"
  | "onShapeClicked"
  | "onOpenPopulateTimeSeries"
  | "onOpenPopulateDocuments"
>;

export type SearchNavigatorProps = Pick<
  NavigatorProps,
  | "onShapeClicked"
  | "onAddFile"
  | "onExistingFileClicked"
  | "onOpenPopulateTimeSeries"
  | "canAddDocuments"
> & {
  searchString: string;
};

export type DocumentCollapseProps = Pick<
  NavigatorProps,
  "onExistingFileClicked" | "onExistingAssetClicked"
> & {
  file: {
    /** Konva / blueprint shape id — unique per FILE_URL instance on the canvas */
    shapeId: string;
    fileName: string;
    /** PDF page for this FILE_URL (exploded pages share one file, different pages). */
    page: number;
    /** When true, append " · Page N" so exploded duplicates are distinguishable. */
    showPageSuffix: boolean;
    id: number;
    externalId: string;
    type: string;
    linkedFileAnnotationShapes: OrnateShapeObject[];
  };
  assets?: Asset[] | undefined;
  annotationLabels: OrnateFileAnnotation[];
  linkedFileAnnotationShapes: OrnateShapeObject[];
  /** O(1) lookups — avoids O(n×m) find() per linked annotation when lists are large. */
  annotationLabelById?: Map<string, OrnateFileAnnotation>;
  assetsByExternalId?: Map<string, Asset>;
};

export type ShapeSelectorProps = Pick<SelectorProps, "onShapeClicked"> & {
  shapeAsset: Asset | undefined;
  shape: Shape;
};
