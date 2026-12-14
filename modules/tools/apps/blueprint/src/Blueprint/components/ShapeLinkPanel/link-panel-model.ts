import type { CdfResource, Link } from "@/Blueprint/Blueprint/LinkControl/types";
import {
  ANNOTATION_DEFAULT_STROKE,
  type ManualLinkKind,
  TIME_SERIES_CHIP_COLOR,
} from "@/Blueprint/utils/annotation-targets";
import { linkKindsOf } from "@/Blueprint/utils/shape-links";
import { IconChartLine, IconFileText, IconHierarchy2 } from "@tabler/icons-react";
import type Konva from "konva";

/** What one shape points at in CDF: the asset or time series it is linked to, or a sheet's file. */
export type LinkedResource = {
  kind: ManualLinkKind | "file";
  name: string;
  externalId: string;
  space?: string;
};

/** Wording and look of each link kind, shared by the search, the actions and the linked row. */
export const LINK_KIND_UI = {
  asset: {
    label: "Link to asset",
    bulkLabel: "Link selected to asset",
    switchLabel: "Switch to asset",
    resourceType: "ASSET",
    placeholder: "Search for asset",
    icon: IconHierarchy2,
    accent: ANNOTATION_DEFAULT_STROKE,
  },
  timeseries: {
    label: "Link to time series",
    bulkLabel: "Link selected to time series",
    switchLabel: "Switch to time series",
    resourceType: "TIMESERIES",
    placeholder: "Search for time series",
    icon: IconChartLine,
    accent: TIME_SERIES_CHIP_COLOR,
  },
} as const;

/** Look of a sheet's own file in the linked row (it can be opened, never changed). */
export const FILE_ROW_UI = { icon: IconFileText, accent: "#6b7280" } as const;

const text = (value: unknown) => (value == null ? "" : String(value).trim());

/**
 * The resource one shape is linked to. A time series wins over an asset (a chip carries both), the
 * same order rule targeting uses; a sheet shows its own file.
 */
export function linkedResourceOf(node: Konva.Node | undefined): LinkedResource | undefined {
  const attrs = node?.attrs as Record<string, unknown> | undefined;
  if (!attrs) return undefined;
  const ts = text(attrs.coreTimeseriesExternalId);
  if (ts) {
    return {
      kind: "timeseries",
      externalId: ts,
      name: text(attrs.coreTimeseriesName) || ts,
      space: text(attrs.coreTimeseriesSpace) || undefined,
    };
  }
  const asset = text(attrs.coreAssetExternalId);
  if (asset) {
    return {
      kind: "asset",
      externalId: asset,
      name: text(attrs.coreAssetName) || asset,
      space: text(attrs.coreAssetSpace) || undefined,
    };
  }
  const fileRef = attrs.fileReference as { externalId?: unknown; space?: unknown } | undefined;
  const file = text(fileRef?.externalId) || text(attrs.coreFileExternalId);
  if (file) {
    return {
      kind: "file",
      externalId: file,
      name: text(attrs.fileName) || file,
      space: text(fileRef?.space) || text(attrs.coreFileSpace) || undefined,
    };
  }
  return undefined;
}

/** The Fusion deep link target of a linked resource ("Open in Search"). */
export function cdfResourceOf(resource: LinkedResource): CdfResource {
  const type = resource.kind === "timeseries" ? "timeSeries" : resource.kind;
  return {
    type,
    externalId: resource.externalId,
    ...(resource.space ? { space: resource.space } : {}),
  } as CdfResource;
}

/** The web links stored on a shape (`links` attr), read fresh on every render. */
export function webLinksOf(node: Konva.Node | undefined): Link[] {
  const links = node?.attrs?.links;
  return Array.isArray(links) ? (links as Link[]) : [];
}

export type LinkSelectionSummary = {
  multiple: boolean;
  /** Selected items that can carry an asset or time series link (sheets are left out). */
  linkableCount: number;
  linkedCount: number;
  /** What a single selected item is linked to (or, for a sheet, its file). */
  linked?: LinkedResource;
  /** Links the selection can be given; a linked drawing can be given either. */
  kinds: ManualLinkKind[];
};

export function summarizeLinkSelection(nodes: readonly Konva.Node[]): LinkSelectionSummary {
  // Sheets can't be linked; they only make the selection a mixed one.
  const linkable = nodes.filter((node) => node.attrs.type !== "FILE_URL");
  const hasSheet = linkable.length < nodes.length;
  const linkedCount = linkable.filter(
    (node) => text(node.attrs.coreAssetExternalId) || text(node.attrs.coreTimeseriesExternalId)
  ).length;
  const kinds = hasSheet
    ? []
    : (["asset", "timeseries"] as const).filter((kind) =>
        nodes.some((node) => linkKindsOf(node).includes(kind))
      );
  return {
    multiple: nodes.length > 1,
    linkableCount: linkable.length,
    linkedCount,
    linked: nodes.length === 1 ? linkedResourceOf(nodes[0]) : undefined,
    kinds,
  };
}

/** Why the Link button can't open: a viewer's selection with no link and no web link. */
export const NOTHING_LINKED_REASON = "Nothing linked";

/**
 * The Link panel would be empty: nothing is linked, there are no web links to list, and the user
 * can't add any. The panel renders nothing then, and the Link button says so instead of opening an
 * empty popup.
 */
export function linkPanelIsEmpty(nodes: readonly Konva.Node[], canEdit: boolean): boolean {
  const first = nodes[0];
  if (!first) return true;
  if (canEdit) return false;
  const { multiple, linked } = summarizeLinkSelection(nodes);
  const webLinks = multiple ? [] : webLinksOf(first);
  return !linked && webLinks.length === 0;
}
