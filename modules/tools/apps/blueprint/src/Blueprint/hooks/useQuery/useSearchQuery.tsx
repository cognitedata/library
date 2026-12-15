import { getAppSettingsFromNode } from "@/Blueprint/service/app-settings.service";
import { useAppConfig } from "@/contexts/AppConfigContext";
import {
  cdmAssetToLegacy,
  cdmFileToLegacy,
  cdmTimeSeriesToLegacy,
  searchAssets,
  searchFiles,
  searchTimeSeries,
} from "@/utils/cdf/cdm-helpers";
import { isPdfFile } from "@/utils/cdf/cdm-types";
import { createLogger } from "@/utils/logger";
import { useCogniteSdk } from "@cognite/app-sdk/react";
import type { Asset, FileInfo, Timeseries } from "@cognite/sdk";
import { useQuery } from "@tanstack/react-query";
import { useMemo } from "react";

import { dropHiddenDuplicateCopies } from "@/Blueprint/utils/timeSeriesSource";
import useConfig from "../useConfig";

const log = createLogger("useSearchQuery");

export const useSearchQuery = (query: string) => {
  const client = useCogniteSdk();
  // Note: useConfig is kept for potential future use but currently unused
  useConfig(client?.project);
  const { config } = useAppConfig();
  const configKey = useMemo(() => JSON.stringify(config), [config]);

  return useQuery({
    queryKey: ["cdf-search-query", query, configKey],
    queryFn: async () => {
      if (!client) {
        return { files: [], assets: [], timeseries: [], filesLinkedToAssetByAssetId: {} };
      }

      if (!query?.trim()) {
        return { files: [], assets: [], timeseries: [], filesLinkedToAssetByAssetId: {} };
      }

      const nodeSettings = getAppSettingsFromNode();
      const fileView = config.File ?? nodeSettings.File;
      const assetView = config.Asset ?? nodeSettings.Asset;
      const timeSeriesView = config["Time Series"] ?? nodeSettings["Time Series"];
      if (!fileView || !assetView || !timeSeriesView) {
        return { files: [], assets: [], timeseries: [], filesLinkedToAssetByAssetId: {} };
      }

      try {
        const [fileInstances, assetInstances, timeSeriesInstances] = await Promise.all([
          searchFiles(client, query, {}, fileView),
          searchAssets(client, query, {}, assetView),
          searchTimeSeries(client, query, {}, timeSeriesView),
        ]);

        log.debug("File instances:", fileInstances);
        log.debug("Asset instances:", assetInstances);

        const assets: Asset[] = assetInstances.map(cdmAssetToLegacy);
        const timeseries: Timeseries[] = dropHiddenDuplicateCopies(
          timeSeriesInstances.map(cdmTimeSeriesToLegacy)
        );

        const files: FileInfo[] = fileInstances
          .filter((instance) => isPdfFile(instance))
          .map((instance) =>
            cdmFileToLegacy(instance, {
              space: fileView.space,
              externalId: fileView.externalId,
              version: fileView.version ?? "v1",
            })
          );

        log.debug("Converted files:", files);
        log.debug("Converted assets:", assets);

        const filesLinkedToAssetByAssetId: Record<number, FileInfo[]> = {};

        return { files, assets, timeseries, filesLinkedToAssetByAssetId };
      } catch (error) {
        log.error("Error during search:", error);
        throw error;
      }
    },
    enabled: Boolean(client && query?.trim()),
  });
};
