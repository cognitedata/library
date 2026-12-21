import { describe, expect, it } from "vitest";
import { cdmAssetToLegacy, cdmTimeSeriesToLegacy } from "./cdm-helpers";
import type { CogniteAssetInstance, CogniteTimeSeriesInstance } from "./cdm-types";

describe("cdm-helpers", () => {
  it("maps CDM asset and time series instances to legacy shapes", () => {
    const asset: CogniteAssetInstance = {
      externalId: "pump-1",
      space: "cdf_cdm",
      id: 7,
      name: "Pump 1",
      description: "Main pump",
      assetClass: "equipment",
      tags: ["critical"],
    };
    const legacyAsset = cdmAssetToLegacy(asset);
    expect(legacyAsset.externalId).toBe("pump-1");
    expect(legacyAsset.metadata?.assetClass).toBe("equipment");
    expect(legacyAsset.metadata?.tags).toBe("critical");

    const ts: CogniteTimeSeriesInstance = {
      externalId: "ts-1",
      space: "cdf_cdm",
      id: 99,
      name: "Temperature",
      unit: "C",
      isStep: true,
      unitExternalId: "degC",
    };
    const legacyTs = cdmTimeSeriesToLegacy(ts);
    expect(legacyTs.externalId).toBe("ts-1");
    expect(legacyTs.unit).toBe("C");
    expect(legacyTs.isStep).toBe(true);
    expect(legacyTs.metadata?.unitExternalId).toBe("degC");
  });
});
