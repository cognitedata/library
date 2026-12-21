import { describe, expect, it, vi } from "vitest";
import {
  buildRelationCardColumnStorageKey,
  buildViewCardFieldStorageKey,
  readStoredCardFieldChoices,
  unionCardFieldKeys,
  writeStoredCardFieldChoices,
} from "./card-field-storage";

describe("card-field-storage", () => {
  it("builds unversioned storage keys", () => {
    const view = { space: "cdf_cdm", externalId: "CogniteAsset", version: "v1" };
    expect(buildViewCardFieldStorageKey("asset-card-fields", view)).toBe(
      "asset-card-fields:cdf_cdm/CogniteAsset"
    );
    expect(buildRelationCardColumnStorageKey(view)).toBe(
      "relation-card-columns:cdf_cdm/CogniteAsset"
    );
  });

  it("round-trips stored choices, returns empty for invalid JSON, and tolerates quota errors", () => {
    const key = "test-card-fields:roundtrip";
    writeStoredCardFieldChoices(key, { description: true, type: false });
    expect(readStoredCardFieldChoices(key)).toEqual({ description: true, type: false });

    localStorage.setItem(`${key}#choices`, "not-json");
    expect(readStoredCardFieldChoices(key)).toEqual({});
    localStorage.removeItem(`${key}#choices`);

    const setItem = vi.spyOn(Storage.prototype, "setItem").mockImplementation(() => {
      throw new DOMException("Quota exceeded", "QuotaExceededError");
    });
    expect(() => writeStoredCardFieldChoices(key, { description: true })).not.toThrow();
    setItem.mockRestore();
  });

  it("unions field keys", () => {
    expect(
      unionCardFieldKeys(["description", "unit"], { description: "Pump" }, ["custom"])
    ).toEqual(["custom", "description", "unit"]);
  });
});
