import { createMockCogniteClient } from "@/test-utils/mockClient";
import { describe, expect, it, vi } from "vitest";
import {
  cdmAssetToLegacy,
  cdmFileToLegacy,
  cdmTimeSeriesToLegacy,
  idEitherToExternalId,
  resolveAssetInstanceSpacesAcrossCandidateViews,
  resolveAssetInstanceSpacesViaViewList,
  retrieveAsset,
  retrieveAssets,
  retrieveFile,
  retrieveFiles,
  retrieveTimeSeries,
  retrieveTimeSeries_single,
  searchAssets,
  searchFiles,
  searchTimeSeries,
} from "./cdm-helpers";
import type { CogniteAssetInstance, CogniteTimeSeriesInstance } from "./cdm-types";

describe("cdm-helpers", () => {
  describe("idEitherToExternalId", () => {
    it("returns externalId when present", () => {
      expect(idEitherToExternalId({ externalId: "asset-1" })).toBe("asset-1");
    });

    it("stringifies numeric id", () => {
      expect(idEitherToExternalId({ id: 42 })).toBe("42");
    });

    it("throws when neither id nor externalId is set", () => {
      expect(() => idEitherToExternalId({} as { externalId: string })).toThrow("Invalid reference");
    });
  });

  describe("cdmAssetToLegacy", () => {
    it("maps CDM asset fields to legacy Asset shape", () => {
      const instance: CogniteAssetInstance = {
        externalId: "pump-1",
        space: "cdf_cdm",
        id: 7,
        name: "Pump 1",
        description: "Main pump",
        assetClass: "equipment",
        type: "rotating",
        tags: ["critical"],
        aliases: ["P-1"],
        sourceId: "src-1",
        sourceContext: "sap",
        customField: "value",
      };

      const legacy = cdmAssetToLegacy(instance);

      expect(legacy.externalId).toBe("pump-1");
      expect(legacy.name).toBe("Pump 1");
      expect(legacy.description).toBe("Main pump");
      expect(legacy.metadata?.assetClass).toBe("equipment");
      expect(legacy.metadata?.tags).toBe("critical");
      expect(legacy.metadata?.customField).toBe("value");
    });
  });

  describe("cdmTimeSeriesToLegacy", () => {
    it("maps CDM time series fields to legacy Timeseries shape", () => {
      const instance: CogniteTimeSeriesInstance = {
        externalId: "ts-1",
        space: "cdf_cdm",
        id: 99,
        name: "Temperature",
        unit: "C",
        isStep: true,
        unitExternalId: "degC",
        tags: ["tag-a"],
      };

      const legacy = cdmTimeSeriesToLegacy(instance);

      expect(legacy.externalId).toBe("ts-1");
      expect(legacy.name).toBe("Temperature");
      expect(legacy.unit).toBe("C");
      expect(legacy.isStep).toBe(true);
      expect(legacy.metadata?.unitExternalId).toBe("degC");
      expect(legacy.metadata?.tags).toBe("tag-a");
    });
  });

  describe("resolveAssetInstanceSpacesViaViewList", () => {
    it("returns empty map for empty input", async () => {
      const client = createMockCogniteClient();
      const result = await resolveAssetInstanceSpacesViaViewList(client, [], {
        space: "cdf_cdm",
        externalId: "CogniteAsset",
        version: "v1",
      });
      expect(result.size).toBe(0);
    });

    it("resolves instance spaces from instances.list", async () => {
      const list = vi.fn().mockResolvedValue({
        items: [
          { externalId: "a1", space: "custom_space" },
          { externalId: "a2", space: "cdf_cdm" },
        ],
      });
      const client = createMockCogniteClient({
        instances: { list } as unknown as typeof client.instances,
      });

      const result = await resolveAssetInstanceSpacesViaViewList(client, ["a1", "a2"], {
        space: "cdf_cdm",
        externalId: "CogniteAsset",
        version: "v1",
      });

      expect(result.get("a1")).toBe("custom_space");
      expect(result.get("a2")).toBe("cdf_cdm");
      expect(list).toHaveBeenCalled();
    });
  });

  describe("resolveAssetInstanceSpacesAcrossCandidateViews", () => {
    it("falls back to later candidate views for unresolved externalIds", async () => {
      const enterpriseView = {
        space: "sp_enterprise_process_industry",
        externalId: "Asset",
        version: "v1",
      };
      const domainView = {
        space: "sp_enterprise_model",
        externalId: "Asset",
        version: "v1.0.2",
      };
      const list = vi
        .fn()
        .mockResolvedValueOnce({ items: [] })
        .mockResolvedValueOnce({
          items: [{ externalId: "asset-1", space: "sp_site_a_assets" }],
        });
      const client = createMockCogniteClient({
        instances: { list } as unknown as typeof client.instances,
      });

      const result = await resolveAssetInstanceSpacesAcrossCandidateViews(
        client,
        ["asset-1"],
        [enterpriseView, domainView]
      );

      expect(result.get("asset-1")).toBe("sp_site_a_assets");
      expect(list).toHaveBeenCalledTimes(2);
    });
  });

  describe("retrieveAssets", () => {
    it("returns empty array for empty externalIds", async () => {
      const client = createMockCogniteClient();
      await expect(retrieveAssets(client, [])).resolves.toEqual([]);
    });

    it("retrieves assets from instances.retrieve", async () => {
      const retrieve = vi.fn().mockResolvedValue({
        items: [
          {
            externalId: "asset-1",
            space: "cdf_cdm",
            instanceType: "node",
            properties: {
              cdf_cdm: { CogniteAsset: { v1: { name: "Pump", description: "Main" } } },
            },
          },
        ],
      });
      const client = createMockCogniteClient({
        instances: { retrieve } as unknown as typeof client.instances,
      });

      const results = await retrieveAssets(client, ["asset-1"]);
      expect(retrieve).toHaveBeenCalled();
      expect(results).toHaveLength(1);
      expect(results[0]?.externalId).toBe("asset-1");
    });
  });

  describe("retrieveTimeSeries", () => {
    it("returns empty array for empty externalIds", async () => {
      const client = createMockCogniteClient();
      await expect(retrieveTimeSeries(client, [])).resolves.toEqual([]);
    });

    it("retrieves time series from instances.retrieve", async () => {
      const retrieve = vi.fn().mockResolvedValue({
        items: [
          {
            externalId: "ts-1",
            space: "cdf_cdm",
            instanceType: "node",
            properties: {
              cdf_cdm: { CogniteTimeSeries: { v1: { name: "Temp", unit: "C" } } },
            },
          },
        ],
      });
      const client = createMockCogniteClient({
        instances: { retrieve } as unknown as typeof client.instances,
      });

      const results = await retrieveTimeSeries(client, ["ts-1"]);
      expect(results[0]?.externalId).toBe("ts-1");
    });
  });

  describe("retrieveFiles and retrieveFile", () => {
    it("returns empty array for empty externalIds", async () => {
      const client = createMockCogniteClient();
      await expect(retrieveFiles(client, [])).resolves.toEqual([]);
    });

    it("retrieves files and single file helper", async () => {
      const retrieve = vi.fn().mockResolvedValue({
        items: [
          {
            externalId: "file-1",
            space: "cdf_cdm",
            instanceType: "node",
            properties: {
              cdf_cdm: {
                CogniteFile: { v1: { name: "Drawing.pdf", mimeType: "application/pdf" } },
              },
            },
          },
        ],
      });
      const client = createMockCogniteClient({
        instances: { retrieve } as unknown as typeof client.instances,
      });

      const files = await retrieveFiles(client, ["file-1"]);
      expect(files[0]?.externalId).toBe("file-1");

      const single = await retrieveFile(client, "file-1");
      expect(single?.externalId).toBe("file-1");
    });
  });

  describe("retrieveAsset and retrieveTimeSeries_single", () => {
    it("retrieveAsset returns first match", async () => {
      const retrieve = vi.fn().mockResolvedValue({
        items: [
          {
            externalId: "a1",
            space: "cdf_cdm",
            instanceType: "node",
            properties: { cdf_cdm: { CogniteAsset: { v1: { name: "A1" } } } },
          },
        ],
      });
      const client = createMockCogniteClient({
        instances: { retrieve } as unknown as typeof client.instances,
      });

      const asset = await retrieveAsset(client, "a1");
      expect(asset?.externalId).toBe("a1");
    });

    it("retrieveTimeSeries_single returns first match", async () => {
      const retrieve = vi.fn().mockResolvedValue({
        items: [
          {
            externalId: "ts-9",
            space: "cdf_cdm",
            instanceType: "node",
            properties: { cdf_cdm: { CogniteTimeSeries: { v1: { name: "Flow" } } } },
          },
        ],
      });
      const client = createMockCogniteClient({
        instances: { retrieve } as unknown as typeof client.instances,
      });

      const ts = await retrieveTimeSeries_single(client, "ts-9");
      expect(ts?.externalId).toBe("ts-9");
    });
  });

  describe("searchTimeSeries and searchFiles", () => {
    it("searchTimeSeries maps search results", async () => {
      const search = vi.fn().mockResolvedValue({
        items: [
          {
            externalId: "ts-1",
            space: "cdf_cdm",
            instanceType: "node",
            properties: { cdf_cdm: { CogniteTimeSeries: { v1: { name: "Pressure" } } } },
          },
        ],
      });
      const client = createMockCogniteClient({
        instances: { search } as unknown as typeof client.instances,
      });

      const results = await searchTimeSeries(client, "pressure");
      expect(results[0]?.externalId).toBe("ts-1");
    });

    it("searchFiles maps search results", async () => {
      const search = vi.fn().mockResolvedValue({
        items: [
          {
            externalId: "f-1",
            space: "cdf_cdm",
            instanceType: "node",
            properties: { cdf_cdm: { CogniteFile: { v1: { name: "Spec.pdf" } } } },
          },
        ],
      });
      const client = createMockCogniteClient({
        instances: { search } as unknown as typeof client.instances,
      });

      const results = await searchFiles(client, "spec");
      expect(results[0]?.externalId).toBe("f-1");
    });
  });

  describe("searchAssets", () => {
    it("maps search results through extractInstanceProps", async () => {
      const search = vi.fn().mockResolvedValue({
        items: [
          {
            externalId: "asset-1",
            space: "cdf_cdm",
            instanceType: "node",
            properties: { cdf_cdm: { CogniteAsset: { v1: { name: "Pump" } } } },
          },
        ],
      });
      const client = createMockCogniteClient({
        instances: { search } as unknown as typeof client.instances,
      });

      const results = await searchAssets(client, "pump");

      expect(search).toHaveBeenCalled();
      expect(results).toHaveLength(1);
      expect(results[0]?.externalId).toBe("asset-1");
    });

    it("rethrows search errors", async () => {
      const client = createMockCogniteClient({
        instances: {
          search: vi.fn().mockRejectedValue(new Error("search failed")),
        } as unknown as typeof client.instances,
      });

      await expect(searchAssets(client, "pump")).rejects.toThrow("search failed");
    });
  });

  describe("retrieveAsset and retrieveTimeSeries_single branches", () => {
    it("retrieveAsset retries resolved space when trimmed instanceSpace misses", async () => {
      const retrieve = vi
        .fn()
        .mockResolvedValueOnce({ items: [] })
        .mockResolvedValueOnce({
          items: [
            {
              externalId: "a1",
              space: "other_space",
              instanceType: "node",
              properties: { cdf_cdm: { CogniteAsset: { v1: { name: "A1" } } } },
            },
          ],
        });
      const list = vi.fn().mockResolvedValue({
        items: [{ externalId: "a1", space: "other_space" }],
      });
      const client = createMockCogniteClient({
        instances: { retrieve, list } as unknown as typeof client.instances,
      });

      const asset = await retrieveAsset(client, "a1", " wrong_space ");
      expect(asset?.externalId).toBe("a1");
    });

    it("retrieveTimeSeries_single falls back to custom view space", async () => {
      const customView = {
        space: "custom_dm",
        externalId: "SiteTimeSeries",
        version: "v1",
      };
      const retrieve = vi
        .fn()
        .mockResolvedValueOnce({ items: [] })
        .mockResolvedValueOnce({
          items: [
            {
              externalId: "ts-custom",
              space: "custom_dm",
              instanceType: "node",
              properties: {
                custom_dm: { SiteTimeSeries: { v1: { name: "Custom TS" } } },
              },
            },
          ],
        });
      const client = createMockCogniteClient({
        instances: { retrieve } as unknown as typeof client.instances,
      });

      const ts = await retrieveTimeSeries_single(client, "ts-custom", { view: customView });
      expect(ts?.externalId).toBe("ts-custom");
    });

    it("retrieveAsset returns undefined for default CDM view when not found", async () => {
      const retrieve = vi.fn().mockResolvedValue({ items: [] });
      const client = createMockCogniteClient({
        instances: { retrieve } as unknown as typeof client.instances,
      });

      const asset = await retrieveAsset(client, "missing-asset");
      expect(asset).toBeUndefined();
      expect(retrieve).toHaveBeenCalledTimes(1);
    });

    it("retrieveTimeSeries_single returns undefined for default CDM view when not found", async () => {
      const retrieve = vi.fn().mockResolvedValue({ items: [] });
      const client = createMockCogniteClient({
        instances: { retrieve } as unknown as typeof client.instances,
      });

      const ts = await retrieveTimeSeries_single(client, "missing-ts");
      expect(ts).toBeUndefined();
      expect(retrieve).toHaveBeenCalledTimes(1);
    });

    it("retrieveAsset uses custom view space when default CDM lookup misses", async () => {
      const customView = {
        space: "custom_dm",
        externalId: "CustomAsset",
        version: "v1",
      };
      const retrieve = vi
        .fn()
        .mockResolvedValueOnce({ items: [] })
        .mockResolvedValueOnce({
          items: [
            {
              externalId: "custom-a1",
              space: "custom_dm",
              instanceType: "node",
              properties: { custom_dm: { CustomAsset: { v1: { name: "Custom" } } } },
            },
          ],
        });
      const client = createMockCogniteClient({
        instances: { retrieve } as unknown as typeof client.instances,
      });

      const asset = await retrieveAsset(client, "custom-a1", undefined, customView);
      expect(asset?.externalId).toBe("custom-a1");
    });

    it("retrieveFiles rethrows retrieve errors", async () => {
      const client = createMockCogniteClient({
        instances: {
          retrieve: vi.fn().mockRejectedValue(new Error("retrieve failed")),
        } as unknown as typeof client.instances,
      });

      await expect(retrieveFiles(client, ["file-1"])).rejects.toThrow("retrieve failed");
    });
  });

  describe("legacy conversion edge cases", () => {
    it("cdmAssetToLegacy maps aliases and skips object properties", () => {
      const legacy = cdmAssetToLegacy({
        externalId: "a1",
        space: "cdf_cdm",
        name: "Asset",
        aliases: ["A-1", "A1"],
        tags: ["critical", "pump"],
        nested: { ignored: true },
      } as never);

      expect(legacy.metadata?.aliases).toBe("A-1, A1");
      expect(legacy.metadata?.tags).toBe("critical, pump");
      expect(legacy.metadata?.nested).toBeUndefined();
    });

    it("cdmTimeSeriesToLegacy maps unitExternalId and aliases", () => {
      const legacy = cdmTimeSeriesToLegacy({
        externalId: "ts-1",
        space: "cdf_cdm",
        name: "TS",
        unitExternalId: "degC",
        aliases: ["T1"],
        tags: ["temp"],
      } as never);

      expect(legacy.metadata?.unitExternalId).toBe("degC");
      expect(legacy.metadata?.aliases).toBe("T1");
    });

    it("cdmAssetToLegacy falls back to externalId when name is missing", () => {
      const legacy = cdmAssetToLegacy({
        externalId: "a-fallback",
        space: "cdf_cdm",
      } as never);
      expect(legacy.name).toBe("a-fallback");
    });

    it("cdmTimeSeriesToLegacy sets isStep from instance", () => {
      const legacy = cdmTimeSeriesToLegacy({
        externalId: "ts-step",
        space: "cdf_cdm",
        name: "Step TS",
        isStep: true,
      } as never);
      expect(legacy.isStep).toBe(true);
    });

    it("cdmFileToLegacy maps view metadata and category", () => {
      const legacy = cdmFileToLegacy(
        {
          externalId: "file-1",
          space: "sp_files",
          name: "Manual.pdf",
          description: "Ops manual",
          mimeType: "application/pdf",
          category: "diagram",
          isUploaded: true,
        } as never,
        { space: "cdf_cdm", externalId: "CogniteFile", version: "v1" }
      );

      expect(legacy.externalId).toBe("file-1");
      expect(legacy.metadata?.instanceSpace).toBe("sp_files");
      expect(legacy.metadata?.viewExternalId).toBe("CogniteFile");
      expect(legacy.metadata?.category).toBe("diagram");
      expect((legacy as { description?: string }).description).toBe("Ops manual");
    });
  });
});
