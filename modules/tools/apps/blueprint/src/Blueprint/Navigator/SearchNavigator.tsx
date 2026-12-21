import { useBlueprintContext } from "@/Blueprint/providers/BlueprintContextProvider";
import { formatCdmFileCategory } from "@/utils/cdf/cdm-types";
import { Button, Flex, Icon } from "@cognite/cogs.js";
import type { Asset, FileInfo, Timeseries } from "@cognite/sdk";
import { type MouseEvent, type ReactNode, useMemo } from "react";
import { useRecoilState } from "recoil";

import { useSearchQuery } from "@/Blueprint/hooks/useQuery/useSearchQuery";
import { activeBlueprintAtom } from "@/Blueprint/state";
import { type OrnateShapeObject, flattenOrnateExport } from "@/ornate/ornate";

import { SearchResultTooltip } from "./SearchResultTooltip";
import type { SearchNavigatorProps } from "./types";

const ICON_MUTED = "var(--cogs-text-icon--muted, #6b7280)";
const TEXT_MUTED = "var(--cogs-text-icon--muted, #6b7280)";

type ResourceKind = "document" | "asset" | "timeseries";

type SearchResultRowData = {
  key: string;
  kind: ResourceKind;
  name: string;
  subtitle?: string;
  inBlueprint: boolean;
  file?: FileInfo;
  asset?: Asset;
  timeseries?: Timeseries;
};

const KIND_ORDER: Record<ResourceKind, number> = {
  document: 0,
  asset: 1,
  timeseries: 2,
};

function normalizeExternalId(externalId: string): string {
  return externalId.includes("/") ? (externalId.split("/").pop() ?? externalId) : externalId;
}

function dedupeKey(externalId: string | undefined, id: number | undefined): string {
  if (externalId && externalId.length > 0) {
    return `ext:${normalizeExternalId(externalId)}`;
  }
  if (id != null && id !== 0) {
    return `id:${id}`;
  }
  return "";
}

function findFirstFileShapeId(
  ornateShapes: OrnateShapeObject[] | undefined,
  file: FileInfo
): string | undefined {
  if (!ornateShapes) {
    return undefined;
  }
  const shape = ornateShapes.find((s) => {
    if (s.attrs?.type !== "FILE_URL") {
      return false;
    }
    const ref = s.attrs?.fileReference;
    if (!ref) {
      return false;
    }
    const refExt = ref.externalId != null ? String(ref.externalId) : "";
    if (file.externalId && refExt.length > 0 && refExt === file.externalId) {
      return true;
    }
    const refId = Number(ref.id);
    if (file.id && file.id !== 0 && Number.isFinite(refId) && refId === file.id) {
      return true;
    }
    return false;
  });
  const id = shape?.attrs?.id;
  return id != null ? String(id) : undefined;
}

function findFirstAssetShapeId(
  ornateShapes: OrnateShapeObject[] | undefined,
  assetExternalId: string | undefined
): string | undefined {
  if (!assetExternalId || !ornateShapes) {
    return undefined;
  }
  const shape = ornateShapes.find(
    (s) =>
      s.attrs?.type !== "FILE_URL" && String(s.attrs?.coreAssetExternalId ?? "") === assetExternalId
  );
  const id = shape?.attrs?.id;
  return id != null ? String(id) : undefined;
}

function timeseriesExternalIdsMatch(shapeExt: string, candidateExt: string | undefined): boolean {
  if (!candidateExt || shapeExt.length === 0) {
    return false;
  }
  if (shapeExt === candidateExt) {
    return true;
  }
  const shapeBare = shapeExt.includes("/") ? (shapeExt.split("/").pop() ?? shapeExt) : shapeExt;
  const candidateBare = candidateExt.includes("/")
    ? (candidateExt.split("/").pop() ?? candidateExt)
    : candidateExt;
  return shapeBare === candidateBare;
}

function findFirstTimeseriesShapeId(
  flatShapes: OrnateShapeObject[] | undefined,
  timeseriesExternalId: string | undefined
): string | undefined {
  if (!timeseriesExternalId || !flatShapes) {
    return undefined;
  }
  const shape = flatShapes.find((s) => {
    const shapeExt = String(s.attrs?.coreTimeseriesExternalId ?? "");
    return timeseriesExternalIdsMatch(shapeExt, timeseriesExternalId);
  });
  const id = shape?.attrs?.id;
  return id != null ? String(id) : undefined;
}

function appendBlueprintTimeseriesRows(
  flatShapes: OrnateShapeObject[],
  query: string,
  pushRow: (row: SearchResultRowData) => void
): void {
  const q = query.trim().toLowerCase();
  if (!q) {
    return;
  }

  const byExt = new Map<string, string>();
  for (const shape of flatShapes) {
    const extRaw = shape.attrs?.coreTimeseriesExternalId;
    if (extRaw == null || String(extRaw).length === 0) {
      continue;
    }
    const ext = String(extRaw);
    const name = String(shape.attrs?.coreTimeseriesName || ext);
    if (!name.toLowerCase().includes(q) && !ext.toLowerCase().includes(q)) {
      continue;
    }
    if (!byExt.has(ext)) {
      byExt.set(ext, name);
    }
  }

  for (const [ext, name] of byExt) {
    const key = dedupeKey(ext, undefined);
    if (!key) {
      continue;
    }
    pushRow({
      key,
      kind: "timeseries",
      name,
      inBlueprint: true,
      timeseries: { externalId: ext, name } as Timeseries,
    });
  }
}

function fileSearchSubtitle(file: FileInfo): string | undefined {
  const description = (file as FileInfo & { description?: string }).description;
  const category = formatCdmFileCategory(file.metadata?.category);
  const parts = [description, category].filter(Boolean);
  return parts.length > 0 ? parts.join(" · ") : undefined;
}

function searchResultTooltipContent(name: string, subtitle?: string): ReactNode {
  if (!subtitle) {
    return name;
  }
  return (
    <div className="max-w-sm whitespace-normal break-words">
      <div>{name}</div>
      <div className="mt-1 text-xs text-gray-500">{subtitle}</div>
    </div>
  );
}

function iconTypeForKind(kind: ResourceKind): "Document" | "Assets" | "Timeseries" {
  if (kind === "document") return "Document";
  if (kind === "asset") return "Assets";
  return "Timeseries";
}

/**
 * Score how well a result name matches the query string.
 * Higher = better match. Used for result ordering.
 *   3 — exact match (case-insensitive)
 *   2 — name starts with query
 *   1 — name contains query anywhere
 *   0 — no match in name (matched via externalId or CDF full-text)
 */
function matchScore(name: string, query: string): number {
  const n = name.toLowerCase();
  const q = query.toLowerCase().trim();
  if (!q) return 1;
  if (n === q) return 3;
  if (n.startsWith(q)) return 2;
  if (n.includes(q)) return 1;
  return 0;
}

export const SearchNavigator = ({
  searchString,
  onAddFile,
  onShapeClicked,
  canAddDocuments = false,
}: SearchNavigatorProps) => {
  const [blueprint] = useRecoilState(activeBlueprintAtom);
  const { ornateViewer } = useBlueprintContext();
  const { data: searchResult, isLoading: isLoadingSearchResults } = useSearchQuery(searchString);

  const flatBlueprintShapes = useMemo(() => {
    // Use live ornate export so stamped attrs (coreAssetExternalId, coreTimeseriesExternalId)
    // are present. blueprint.ornateShapes (atom snapshot) only has these after persist().
    const liveExport = ornateViewer?.current?.export();
    const source = liveExport && liveExport.length > 0 ? liveExport : blueprint?.ornateShapes;
    return flattenOrnateExport(source);
  }, [ornateViewer, blueprint?.ornateShapes]);

  const resultRows = useMemo(() => {
    if (!searchResult) {
      return [] as SearchResultRowData[];
    }

    const seen = new Set<string>();
    const rows: SearchResultRowData[] = [];

    const pushRow = (row: SearchResultRowData) => {
      if (seen.has(row.key)) {
        return;
      }
      seen.add(row.key);
      rows.push(row);
    };

    // Documents: show all results; inBlueprint drives navigate vs add behaviour.
    for (const file of searchResult.files) {
      const key = dedupeKey(file.externalId, file.id);
      if (!key) continue;
      pushRow({
        key,
        kind: "document",
        name: file.name || file.externalId || "Document",
        subtitle: fileSearchSubtitle(file),
        inBlueprint: Boolean(findFirstFileShapeId(flatBlueprintShapes, file)),
        file,
      });
    }

    // Assets: only show assets that are already on the blueprint.
    for (const asset of searchResult.assets) {
      const key = dedupeKey(asset.externalId, asset.id);
      if (!key) continue;
      const assetShapeId = findFirstAssetShapeId(flatBlueprintShapes, asset.externalId);
      if (!assetShapeId) continue;
      pushRow({
        key,
        kind: "asset",
        name: asset.name || asset.externalId || "Asset",
        inBlueprint: true,
        asset,
      });
    }

    // Timeseries from CDF search: only show those already on the blueprint.
    for (const timeseries of searchResult.timeseries ?? []) {
      const key = dedupeKey(timeseries.externalId, timeseries.id);
      if (!key) continue;
      const tsShapeId = findFirstTimeseriesShapeId(flatBlueprintShapes, timeseries.externalId);
      if (!tsShapeId) continue;
      pushRow({
        key,
        kind: "timeseries",
        name: timeseries.name || timeseries.externalId || "Timeseries",
        inBlueprint: true,
        timeseries,
      });
    }

    // Timeseries sourced directly from canvas shapes (always on blueprint).
    appendBlueprintTimeseriesRows(flatBlueprintShapes, searchString, pushRow);

    return rows.sort((a, b) => {
      if (a.inBlueprint !== b.inBlueprint) {
        return a.inBlueprint ? -1 : 1;
      }
      // Better substring match first (starts-with beats contains beats no-name-match)
      const scoreDiff = matchScore(b.name, searchString) - matchScore(a.name, searchString);
      if (scoreDiff !== 0) return scoreDiff;
      // Within same match quality, group by kind (document → asset → timeseries)
      const kindDiff = KIND_ORDER[a.kind] - KIND_ORDER[b.kind];
      if (kindDiff !== 0) return kindDiff;
      // Finally alphabetical
      return a.name.localeCompare(b.name, undefined, { sensitivity: "base" });
    });
  }, [searchResult, flatBlueprintShapes, searchString]);

  if (isLoadingSearchResults) {
    return (
      <Flex justifyContent="center" style={{ padding: "12px 16px" }}>
        <Icon type="Loader" size={16} />
      </Flex>
    );
  }

  if (resultRows.length === 0) {
    return (
      <Flex style={{ padding: "8px 16px", color: TEXT_MUTED, fontSize: 12 }}>
        No resources found
      </Flex>
    );
  }

  const handleRowClick = (row: SearchResultRowData) => {
    if (row.kind === "document" && row.file) {
      if (row.inBlueprint) {
        const shapeId = findFirstFileShapeId(flatBlueprintShapes, row.file);
        if (shapeId) onShapeClicked(shapeId);
      } else if (canAddDocuments) {
        onAddFile(row.file);
      }
      return;
    }

    if (row.kind === "asset" && row.asset) {
      const shapeId = findFirstAssetShapeId(flatBlueprintShapes, row.asset.externalId);
      if (shapeId) onShapeClicked(shapeId);
      return;
    }

    if (row.kind === "timeseries" && row.timeseries) {
      const shapeId = findFirstTimeseriesShapeId(flatBlueprintShapes, row.timeseries.externalId);
      if (shapeId) onShapeClicked(shapeId);
    }
  };

  const handleAddClick = (row: SearchResultRowData) => (e: MouseEvent) => {
    e.stopPropagation();
    if (canAddDocuments && row.kind === "document" && row.file) {
      onAddFile(row.file);
    }
  };

  return (
    <div className="flex min-h-0 min-w-0 flex-1 flex-col overflow-x-hidden overflow-y-auto">
      <div className="flex min-w-0 shrink-0 flex-col gap-px overflow-x-hidden px-2 pb-2">
        {resultRows.map((row) => {
          // Documents not on the blueprint show an Add button.
          // Assets and timeseries are only shown when inBlueprint=true, so they never need Add.
          const showAdd = canAddDocuments && row.kind === "document" && !row.inBlueprint;
          const isInteractive = row.kind !== "document" || row.inBlueprint || canAddDocuments;
          return (
            <div
              key={row.key}
              role={isInteractive ? "button" : undefined}
              tabIndex={isInteractive ? 0 : undefined}
              className={`block min-h-[36px] w-full min-w-0 overflow-x-hidden rounded border-none bg-transparent p-0 text-left transition-colors duration-100 focus-visible:outline-2 focus-visible:outline-indigo-500 focus-visible:-outline-offset-2 ${
                isInteractive ? "cursor-pointer hover:bg-gray-50" : "cursor-default"
              }`}
              onClick={isInteractive ? () => handleRowClick(row) : undefined}
              onKeyDown={
                isInteractive
                  ? (e) => {
                      if (e.key === "Enter" || e.key === " ") {
                        e.preventDefault();
                        handleRowClick(row);
                      }
                    }
                  : undefined
              }
            >
              <div className="flex w-full min-w-0 items-start justify-start gap-2 px-2 py-1 [&_.cogs-icon]:mt-0.5 [&_.cogs-icon]:shrink-0">
                <Icon
                  type={iconTypeForKind(row.kind)}
                  size={16}
                  style={{ color: ICON_MUTED, flexShrink: 0 }}
                />
                <div className="min-w-0 flex-1 overflow-x-hidden">
                  <SearchResultTooltip content={searchResultTooltipContent(row.name, row.subtitle)}>
                    <span className="block min-w-0 truncate text-sm leading-5">{row.name}</span>
                    {row.subtitle ? (
                      <span className="block min-w-0 truncate text-[11px] leading-[14px] text-gray-400">
                        {row.subtitle}
                      </span>
                    ) : null}
                  </SearchResultTooltip>
                </div>
                {showAdd && (
                  <div className="ml-auto flex h-6 w-6 shrink-0 items-center justify-center">
                    <Button
                      type="ghost"
                      size="small"
                      aria-label="Add document to blueprint"
                      onClick={handleAddClick(row)}
                      className="min-h-6 min-w-6 p-0.5"
                    >
                      <Icon type="Add" size={16} />
                    </Button>
                  </div>
                )}
              </div>
            </div>
          );
        })}
      </div>
    </div>
  );
};
