import { resolvedAppView } from "@/Blueprint/service/app-settings.service";
import { getLimits } from "@/app-config";
import { useAppConfig } from "@/contexts/AppConfigContext";
import { extractInstanceProps } from "@/utils/cdf";
import { cdmFileToLegacy, searchFiles } from "@/utils/cdf/cdm-helpers";
import type { CogniteFileInstance } from "@/utils/cdf/cdm-types";
import { isPdfFile } from "@/utils/cdf/cdm-types";
import { getCdmSpace } from "@/utils/cdf/cdm-views";
import { withDmsLeafRetry } from "@/utils/cdf/dms-concurrency";
import { CACHE_STALE_TIME, useSDK } from "@/utils/react";
import type { CogniteClient, FileInfo } from "@cognite/sdk";
import { useQuery } from "@tanstack/react-query";
import { useCallback, useMemo, useState } from "react";

export type PopulateDocumentsAssetShape = {
  assetExternalId: string;
  assetSpace?: string;
};

export type UsePopulateDocumentsOptions = {
  /** When false, CDF queries do not run (e.g. modal closed). Defaults to true. */
  isOpen?: boolean;
  searchQuery?: string;
  assetShapes?: PopulateDocumentsAssetShape[];
};

const EMPTY_SET = new Set<string>();

function toLegacyPdfFiles(
  instances: CogniteFileInstance[],
  fileView: ReturnType<typeof resolvedAppView>
): FileInfo[] {
  const viewRef = {
    space: fileView.space,
    externalId: fileView.externalId,
    version: fileView.version ?? "v1",
  };
  return instances
    .filter((instance) => isPdfFile(instance))
    .map((instance) => cdmFileToLegacy(instance, viewRef));
}

function unwrapFileNodes(
  nodes: Awaited<ReturnType<CogniteClient["instances"]["list"]>>["items"],
  fileView: ReturnType<typeof resolvedAppView>
): CogniteFileInstance[] {
  return nodes.map((node) => extractInstanceProps<CogniteFileInstance>(node, fileView));
}

async function listFileNodes(
  sdk: CogniteClient,
  fileView: ReturnType<typeof resolvedAppView>,
  options: {
    filter?: Parameters<CogniteClient["instances"]["list"]>[0]["filter"];
    sort?: Parameters<CogniteClient["instances"]["list"]>[0]["sort"];
    limit?: number;
    paginateAll?: boolean;
  } = {}
): Promise<Awaited<ReturnType<CogniteClient["instances"]["list"]>>["items"]> {
  const { filter, sort, limit = 1000, paginateAll = false } = options;
  const allRaw: Awaited<ReturnType<CogniteClient["instances"]["list"]>>["items"] = [];
  let nextCursor: string | undefined;

  do {
    const resp = await withDmsLeafRetry("populateDocuments instances.list", () =>
      sdk.instances.list({
        instanceType: "node",
        sources: [
          {
            source: {
              type: "view",
              space: fileView.space,
              externalId: fileView.externalId,
              version: fileView.version,
            },
          },
        ],
        filter: filter as Parameters<typeof sdk.instances.list>[0]["filter"],
        sort,
        limit: paginateAll ? 1000 : limit,
        cursor: nextCursor,
      } as Parameters<typeof sdk.instances.list>[0])
    );
    allRaw.push(...resp.items);
    nextCursor = resp.nextCursor;
    if (!paginateAll) break;
  } while (nextCursor);

  return paginateAll ? allRaw : allRaw.slice(0, limit);
}

async function listRecentFileInstances(
  sdk: CogniteClient,
  fileView: ReturnType<typeof resolvedAppView>,
  sortProperty: "lastUpdatedTime" | "createdTime"
): Promise<CogniteFileInstance[]> {
  // Only the search endpoint sorts by an instance's own timestamps (`["createdTime"]`,
  // `["lastUpdatedTime"]`); `instances.list` refuses them in every form, so a sorted list request
  // was a 400 on every open and the section only worked through the fallback below.
  try {
    const response = await withDmsLeafRetry("populateDocuments instances.search", () =>
      sdk.instances.search({
        view: {
          type: "view",
          space: fileView.space,
          externalId: fileView.externalId,
          version: fileView.version,
        },
        instanceType: "node",
        sort: [{ property: [sortProperty], direction: "descending" }],
        limit: getLimits().recentFilesLimit,
      } as Parameters<typeof sdk.instances.search>[0])
    );
    return unwrapFileNodes(
      (response.items ?? []) as Awaited<ReturnType<CogniteClient["instances"]["list"]>>["items"],
      fileView
    );
  } catch {
    const raw = await listFileNodes(sdk, fileView, {
      limit: getLimits().recentFilesLimit * 2,
      paginateAll: false,
    });
    const instances = unwrapFileNodes(raw, fileView);
    return instances
      .sort((a, b) => {
        const aTime = Date.parse(String(a.uploadedTime ?? 0));
        const bTime = Date.parse(String(b.uploadedTime ?? 0));
        return bTime - aTime;
      })
      .slice(0, getLimits().recentFilesLimit);
  }
}

export function usePopulateDocuments(
  existingFileExternalIds: Set<string> = EMPTY_SET,
  options: UsePopulateDocumentsOptions = {}
) {
  const { isOpen = true, searchQuery = "", assetShapes = [] } = options;
  const { sdk } = useSDK();
  const { config } = useAppConfig();
  const [selectedExternalIds, setSelectedExternalIds] = useState<Set<string>>(new Set());

  const fileView = useMemo(() => resolvedAppView(config, "File"), [config]);
  const trimmedQuery = searchQuery.trim();
  const isSearchMode = trimmedQuery.length > 0;

  const uniqueAssets = useMemo(() => {
    const seen = new Set<string>();
    return assetShapes.filter((a) => {
      if (seen.has(a.assetExternalId)) return false;
      seen.add(a.assetExternalId);
      return true;
    });
  }, [assetShapes]);

  const assetsKey = useMemo(
    () =>
      uniqueAssets
        .map((a) => `${a.assetSpace ?? getCdmSpace()}:${a.assetExternalId}`)
        .sort()
        .join("|"),
    [uniqueAssets]
  );

  const viewKey = `${fileView.space}/${fileView.externalId}/${fileView.version}`;

  const { data: linkedFiles = [], isLoading: isLoadingLinked } = useQuery({
    queryKey: ["populate-documents-linked", assetsKey, viewKey],
    queryFn: async (): Promise<FileInfo[]> => {
      if (!sdk || uniqueAssets.length === 0) return [];

      const assetReferences = uniqueAssets.map((a) => ({
        space: a.assetSpace ?? getCdmSpace(),
        externalId: a.assetExternalId,
      }));

      const filter = {
        containsAny: {
          property: [fileView.space, `${fileView.externalId}/${fileView.version}`, "assets"],
          values: assetReferences,
        },
      };

      const raw = await listFileNodes(sdk, fileView, { filter, paginateAll: true });
      return toLegacyPdfFiles(unwrapFileNodes(raw, fileView), fileView);
    },
    enabled: !!sdk && isOpen && !isSearchMode && uniqueAssets.length > 0,
    staleTime: CACHE_STALE_TIME.MEDIUM,
  });

  const { data: recentlyUpdatedFiles = [], isLoading: isLoadingRecentlyUpdated } = useQuery({
    queryKey: ["populate-documents-recently-updated", viewKey],
    queryFn: async (): Promise<FileInfo[]> => {
      if (!sdk) return [];
      const instances = await listRecentFileInstances(sdk, fileView, "lastUpdatedTime");
      return toLegacyPdfFiles(instances, fileView);
    },
    enabled: !!sdk && isOpen && !isSearchMode,
    staleTime: CACHE_STALE_TIME.MEDIUM,
  });

  const { data: recentlyAddedFiles = [], isLoading: isLoadingRecentlyAdded } = useQuery({
    queryKey: ["populate-documents-recently-added", viewKey],
    queryFn: async (): Promise<FileInfo[]> => {
      if (!sdk) return [];
      const instances = await listRecentFileInstances(sdk, fileView, "createdTime");
      return toLegacyPdfFiles(instances, fileView);
    },
    enabled: !!sdk && isOpen && !isSearchMode,
    staleTime: CACHE_STALE_TIME.MEDIUM,
  });

  const { data: files = [], isLoading } = useQuery({
    queryKey: ["populate-documents-search", trimmedQuery, viewKey],
    queryFn: async (): Promise<FileInfo[]> => {
      if (!sdk || !trimmedQuery) return [];
      const instances = await searchFiles(sdk, trimmedQuery, {}, fileView);
      return toLegacyPdfFiles(instances, fileView);
    },
    enabled: !!sdk && isOpen && isSearchMode,
    staleTime: CACHE_STALE_TIME.MEDIUM,
  });

  const isOnCanvas = useCallback(
    (file: FileInfo) => {
      const ext = file.externalId != null ? String(file.externalId).trim() : "";
      return ext ? existingFileExternalIds.has(ext) : false;
    },
    [existingFileExternalIds]
  );

  const toggleItem = useCallback(
    (file: FileInfo) => {
      if (isOnCanvas(file)) return;
      const ext = file.externalId != null ? String(file.externalId).trim() : "";
      if (!ext) return;
      setSelectedExternalIds((prev) => {
        const next = new Set(prev);
        if (next.has(ext)) next.delete(ext);
        else next.add(ext);
        return next;
      });
    },
    [isOnCanvas]
  );

  const isSelected = useCallback(
    (file: FileInfo) => {
      const ext = file.externalId != null ? String(file.externalId).trim() : "";
      return ext ? selectedExternalIds.has(ext) : false;
    },
    [selectedExternalIds]
  );

  const selectAll = useCallback(
    (fileList: FileInfo[]) => {
      setSelectedExternalIds((prev) => {
        const next = new Set(prev);
        for (const file of fileList) {
          if (isOnCanvas(file)) continue;
          const ext = file.externalId != null ? String(file.externalId).trim() : "";
          if (ext) next.add(ext);
        }
        return next;
      });
    },
    [isOnCanvas]
  );

  const deselectAll = useCallback((fileList: FileInfo[]) => {
    setSelectedExternalIds((prev) => {
      const next = new Set(prev);
      for (const file of fileList) {
        const ext = file.externalId != null ? String(file.externalId).trim() : "";
        if (ext) next.delete(ext);
      }
      return next;
    });
  }, []);

  const resetSelections = useCallback(() => setSelectedExternalIds(new Set()), []);

  const allKnownFilesByExt = useMemo(() => {
    const byExt = new Map<string, FileInfo>();
    for (const file of [...linkedFiles, ...recentlyUpdatedFiles, ...recentlyAddedFiles, ...files]) {
      const ext = String(file.externalId ?? "").trim();
      if (ext) byExt.set(ext, file);
    }
    return byExt;
  }, [linkedFiles, recentlyUpdatedFiles, recentlyAddedFiles, files]);

  const selections: FileInfo[] = useMemo(() => {
    const result: FileInfo[] = [];
    for (const ext of selectedExternalIds) {
      const file = allKnownFilesByExt.get(ext);
      if (file && !isOnCanvas(file)) result.push(file);
    }
    return result;
  }, [allKnownFilesByExt, isOnCanvas, selectedExternalIds]);

  return {
    linkedFiles,
    recentlyUpdatedFiles,
    recentlyAddedFiles,
    files,
    isLoadingLinked,
    isLoadingRecentlyUpdated,
    isLoadingRecentlyAdded,
    isLoading,
    selections,
    isSelected,
    isOnCanvas,
    toggleItem,
    selectAll,
    deselectAll,
    resetSelections,
  };
}
