import { beforeEach, describe, expect, it, vi } from "vitest";

import {
  buildCardFieldChoicesStorageKey,
  buildLegacyRelationCardColumnStorageKey,
  buildRelationCardColumnStorageKey,
  buildVersionedViewCardFieldStorageKey,
  buildViewCardFieldStorageKey,
  cardFieldChoicesFromLegacyList,
  isPropertyCardFieldKey,
  mergeCardFieldLists,
  readCardFieldChoicesWithFallback,
  readLegacyCardFieldList,
  readRelationCardColumnFields,
  readStoredCardFieldChoices,
  readStoredCardFields,
  resolveCardFieldChoices,
  safeLocalStorageSetItem,
  subscribeToCardFieldChoices,
  unionCardFieldKeys,
  writeStoredCardFieldChoices,
  writeStoredCardFields,
} from "./card-field-storage";

describe("card-field-storage", () => {
  it("buildViewCardFieldStorageKey keys the view without its version", () => {
    const view = { space: "cdf_cdm", externalId: "CogniteAsset", version: "v1" };
    expect(buildViewCardFieldStorageKey("asset-card-fields", view)).toBe(
      "asset-card-fields:cdf_cdm/CogniteAsset"
    );
    expect(buildViewCardFieldStorageKey("asset-card-fields", { ...view, version: "v2" })).toBe(
      "asset-card-fields:cdf_cdm/CogniteAsset"
    );
    expect(buildVersionedViewCardFieldStorageKey("asset-card-fields", view)).toBe(
      "asset-card-fields:cdf_cdm/CogniteAsset@v1"
    );
  });

  it("readStoredCardFields returns null for missing or invalid JSON", () => {
    const key = "test-card-fields:missing";
    localStorage.removeItem(key);
    expect(readStoredCardFields(key)).toBeNull();
    localStorage.setItem(key, "not-json");
    expect(readStoredCardFields(key)).toBeNull();
    localStorage.removeItem(key);
  });

  it("buildRelationCardColumnStorageKey keys the view without its version", () => {
    expect(
      buildRelationCardColumnStorageKey({
        space: "custom",
        externalId: "InspectionTask",
        version: "v1",
      })
    ).toBe("relation-card-columns:custom/InspectionTask");
  });

  it("buildLegacyRelationCardColumnStorageKey encodes view name only", () => {
    expect(buildLegacyRelationCardColumnStorageKey("InspectionTask")).toBe(
      "relation-card-columns:InspectionTask"
    );
  });

  it("readRelationCardColumnFields falls back to legacy key", () => {
    const view = { space: "custom", externalId: "InspectionTask", version: "v1" };
    localStorage.setItem(
      buildLegacyRelationCardColumnStorageKey("InspectionTask"),
      JSON.stringify(["status"])
    );
    expect(readRelationCardColumnFields(view)).toEqual(["status"]);
    localStorage.removeItem(buildLegacyRelationCardColumnStorageKey("InspectionTask"));
  });

  it("writeStoredCardFields does not throw when localStorage quota is exceeded", () => {
    const key = "test-card-fields:quota";
    const setItem = vi.spyOn(Storage.prototype, "setItem").mockImplementation(() => {
      throw new DOMException("Quota exceeded", "QuotaExceededError");
    });

    expect(() => writeStoredCardFields(key, ["description"])).not.toThrow();

    setItem.mockRestore();
  });

  it("writeStoredCardFields round-trips string arrays", () => {
    const key = "test-card-fields:roundtrip";
    writeStoredCardFields(key, ["description", "type"]);
    expect(readStoredCardFields(key)).toEqual(["description", "type"]);
    localStorage.removeItem(key);
  });

  it("unionCardFieldKeys merges view schema and instance keys", () => {
    expect(
      unionCardFieldKeys(
        ["description", "unit"],
        { description: "Pump", externalId: "p-1", space: "cdf_cdm" },
        ["custom"]
      )
    ).toEqual(["custom", "description", "unit"]);
  });

  it("readStoredCardFields returns null for empty stored array", () => {
    const key = "test-card-fields:empty";
    localStorage.setItem(key, JSON.stringify([]));
    expect(readStoredCardFields(key)).toBeNull();
    localStorage.removeItem(key);
  });

  it("readRelationCardColumnFields prefers view-triplet key over legacy", () => {
    const view = { space: "custom", externalId: "InspectionTask", version: "v1" };
    localStorage.setItem(
      buildLegacyRelationCardColumnStorageKey("InspectionTask"),
      JSON.stringify(["legacy"])
    );
    localStorage.setItem(buildRelationCardColumnStorageKey(view), JSON.stringify(["triplet"]));
    expect(readRelationCardColumnFields(view)).toEqual(["triplet"]);
    localStorage.removeItem(buildLegacyRelationCardColumnStorageKey("InspectionTask"));
    localStorage.removeItem(buildRelationCardColumnStorageKey(view));
  });

  it("mergeCardFieldLists deduplicates fields in order", () => {
    expect(mergeCardFieldLists(["name", "type"], ["type", "status"], ["", "name"])).toEqual([
      "name",
      "type",
      "status",
    ]);
  });

  it("safeLocalStorageSetItem swallows quota errors", () => {
    const setItem = vi.spyOn(Storage.prototype, "setItem").mockImplementation(() => {
      throw new DOMException("Quota exceeded", "QuotaExceededError");
    });
    expect(() => safeLocalStorageSetItem("quota-key", "value")).not.toThrow();
    setItem.mockRestore();
  });

  it("readStoredCardFields reads from sessionStorage when localStorage is empty", () => {
    const key = "test-card-fields:session-read";
    localStorage.removeItem(key);
    sessionStorage.setItem(key, JSON.stringify(["status"]));
    expect(readStoredCardFields(key)).toEqual(["status"]);
    sessionStorage.removeItem(key);
  });

  it("unionCardFieldKeys never lists the numeric id extractInstanceProps adds", () => {
    expect(unionCardFieldKeys([], { id: 123, name: "Pump", externalId: "p-1" })).toEqual(["name"]);
  });

  it("unionCardFieldKeys excludes the keys it is told to", () => {
    const exclude = new Set(["parent", "timeseries"]);
    expect(
      unionCardFieldKeys(
        ["description", "parent"],
        { description: "Pump", parent: { externalId: "root" }, timeseries: [] },
        [],
        exclude
      )
    ).toEqual(["description"]);
  });

  it("readRelationCardColumnFields falls back to legacy storage key", () => {
    const view = { space: "cdf_cdm", externalId: "WorkOrder", version: "v1" };
    const legacyKey = buildLegacyRelationCardColumnStorageKey("WorkOrder");
    localStorage.removeItem(buildRelationCardColumnStorageKey(view));
    localStorage.setItem(legacyKey, JSON.stringify(["priority"]));
    expect(readRelationCardColumnFields(view)).toEqual(["priority"]);
    localStorage.removeItem(legacyKey);
  });

  it("readStoredCardFields returns null for empty stored arrays", () => {
    const key = "test-card-fields:empty-array";
    localStorage.setItem(key, JSON.stringify([]));
    expect(readStoredCardFields(key)).toBeNull();
    localStorage.removeItem(key);
  });
});

describe("card field choices", () => {
  const key = "asset-card-fields:cdf_cdm/CogniteAsset@v1";
  const choicesKey = buildCardFieldChoicesStorageKey(key);

  beforeEach(() => {
    localStorage.clear();
    sessionStorage.clear();
  });

  it("stores choices next to the property list, which keeps its old format", () => {
    localStorage.setItem(key, JSON.stringify(["description", "type"]));

    writeStoredCardFieldChoices(key, { "section:trend": false, "rule:units": true });

    expect(choicesKey).toBe(`${key}#choices`);
    expect(JSON.parse(localStorage.getItem(choicesKey) ?? "null")).toEqual({
      "section:trend": false,
      "rule:units": true,
    });
    expect(localStorage.getItem(key)).toBe(JSON.stringify(["description", "type"]));
    expect(readStoredCardFields(key)).toEqual(["description", "type"]);
  });

  it("reads no choices for old saved data", () => {
    localStorage.setItem(key, JSON.stringify(["description"]));
    expect(readStoredCardFieldChoices(key)).toEqual({});
  });

  it("ignores invalid choice payloads and non-boolean values", () => {
    localStorage.setItem(choicesKey, "not-json");
    expect(readStoredCardFieldChoices(key)).toEqual({});
    localStorage.setItem(choicesKey, JSON.stringify(["section:trend"]));
    expect(readStoredCardFieldChoices(key)).toEqual({});
    localStorage.setItem(choicesKey, JSON.stringify({ "section:trend": "no", "rule:units": true }));
    expect(readStoredCardFieldChoices(key)).toEqual({ "rule:units": true });
  });

  it("falls back to sessionStorage when localStorage refuses the write", () => {
    const setItem = vi.spyOn(localStorage, "setItem").mockImplementation(() => {
      throw new DOMException("Quota exceeded", "QuotaExceededError");
    });

    writeStoredCardFieldChoices(key, { "section:trend": false });
    setItem.mockRestore();

    expect(localStorage.getItem(choicesKey)).toBeNull();
    expect(readStoredCardFieldChoices(key)).toEqual({ "section:trend": false });
  });

  it("notifies subscribers of the same key even when storage is unavailable", () => {
    const setItem = vi.spyOn(Storage.prototype, "setItem").mockImplementation(() => {
      throw new DOMException("Quota exceeded", "QuotaExceededError");
    });
    const onChange = vi.fn();
    const onOtherChange = vi.fn();
    const unsubscribe = subscribeToCardFieldChoices(key, onChange);
    const unsubscribeOther = subscribeToCardFieldChoices("timeseries-card-fields:x", onOtherChange);

    writeStoredCardFieldChoices(key, { "rule:basis": false });
    unsubscribe();
    writeStoredCardFieldChoices(key, { "rule:basis": true });
    unsubscribeOther();
    setItem.mockRestore();

    expect(onChange).toHaveBeenCalledTimes(1);
    expect(onChange).toHaveBeenCalledWith({ "rule:basis": false });
    expect(onOtherChange).not.toHaveBeenCalled();
  });
});

describe("card field choices across versions and old saved lists", () => {
  const key = "asset-card-fields:cdf_cdm/CogniteAsset";

  beforeEach(() => {
    localStorage.clear();
    sessionStorage.clear();
  });

  it("tells property keys from built-in keys", () => {
    expect(isPropertyCardFieldKey("description")).toBe(true);
    expect(isPropertyCardFieldKey("section:trend")).toBe(false);
    expect(isPropertyCardFieldKey("rule:basis")).toBe(false);
  });

  it("reads the choices of the newest old per-version key", () => {
    writeStoredCardFieldChoices(`${key}@v1`, { "rule:units": true });
    writeStoredCardFieldChoices(`${key}@v10`, { "rule:units": false });
    writeStoredCardFieldChoices(`${key}X@v11`, { "rule:basis": false });
    expect(readCardFieldChoicesWithFallback(key)).toEqual({ "rule:units": false });
  });

  it("prefers the version-less key's own choices", () => {
    writeStoredCardFieldChoices(`${key}@v1`, { "rule:units": true });
    writeStoredCardFieldChoices(key, { "rule:units": false });
    expect(readCardFieldChoicesWithFallback(key)).toEqual({ "rule:units": false });
  });

  it("reads an old list: own key, then other versions, then legacy keys, de-duplicated", () => {
    localStorage.setItem("legacy", JSON.stringify(["c"]));
    expect(readLegacyCardFieldList(key, ["legacy"])).toEqual(["c"]);
    localStorage.setItem(`${key}@v1`, JSON.stringify(["b", "b"]));
    expect(readLegacyCardFieldList(key, ["legacy"])).toEqual(["b"]);
    localStorage.setItem(key, JSON.stringify(["a"]));
    expect(readLegacyCardFieldList(key, ["legacy"])).toEqual(["a"]);
  });

  it("never reads a choices map as an old list", () => {
    writeStoredCardFieldChoices(`${key}@v1`, { unit: true });
    expect(readLegacyCardFieldList(key)).toBeNull();
  });

  it("turns an old list into choices: listed on, unlisted defaults off", () => {
    expect(
      cardFieldChoicesFromLegacyList(["unit", "type"], ["description", "type", "tags"])
    ).toEqual({ description: false, tags: false, type: true, unit: true });
    expect(
      cardFieldChoicesFromLegacyList(["unit"], ["description", "type"], ["description"])
    ).toEqual({ type: false, unit: true });
  });

  it("migrates an old list only while no property choice exists", () => {
    localStorage.setItem(`${key}@v1`, JSON.stringify(["unit"]));
    writeStoredCardFieldChoices(`${key}@v1`, { "section:trend": false });

    expect(resolveCardFieldChoices({ storageKey: key, defaultFields: ["type"] })).toEqual({
      choices: { type: false, unit: true, "section:trend": false },
      migrated: true,
    });

    writeStoredCardFieldChoices(key, { type: true });
    expect(resolveCardFieldChoices({ storageKey: key, defaultFields: ["type"] })).toEqual({
      choices: { type: true },
      migrated: false,
    });
  });
});
