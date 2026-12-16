import { act } from "@testing-library/react";
import { beforeEach, describe, expect, it } from "vitest";

import {
  useAssetCardFieldStorageKey,
  useBuiltInCardFields,
  useTimeSeriesCardFieldStorageKey,
} from "@/Blueprint/hooks/useBuiltInCardFields";
import {
  CARD_SECTION_KEYS,
  RULE_DETAIL_FIELDS,
  RULE_DETAIL_KEYS,
  TIMESERIES_CARD_BUILT_IN_FIELDS,
} from "@/Blueprint/utils/card-field-groups";
import {
  readStoredCardFieldChoices,
  writeStoredCardFieldChoices,
} from "@/Blueprint/utils/card-field-storage";
import { renderHookWithProviders } from "@/test-utils/renderWithProviders";

const storageKey = "timeseries-card-fields:cdf_cdm/CogniteTimeSeries@v1";

const DEFAULT_VISIBLE = [
  CARD_SECTION_KEYS.latestValue,
  CARD_SECTION_KEYS.trend,
  CARD_SECTION_KEYS.appliedRules,
  RULE_DETAIL_KEYS.basis,
  RULE_DETAIL_KEYS.documentReference,
];

describe("useBuiltInCardFields", () => {
  beforeEach(() => {
    localStorage.clear();
  });

  it("shows the defaults when nothing is stored", () => {
    const { result } = renderHookWithProviders(() =>
      useBuiltInCardFields(storageKey, TIMESERIES_CARD_BUILT_IN_FIELDS)
    );
    expect(result.current.visibleBuiltInFields).toEqual(DEFAULT_VISIBLE);
  });

  it("keeps defaults for fields a stored choice doesn't mention", () => {
    writeStoredCardFieldChoices(storageKey, { [RULE_DETAIL_KEYS.units]: true });

    const { result } = renderHookWithProviders(() =>
      useBuiltInCardFields(storageKey, TIMESERIES_CARD_BUILT_IN_FIELDS)
    );

    expect(result.current.visibleBuiltInFields).toEqual([
      ...DEFAULT_VISIBLE,
      RULE_DETAIL_KEYS.units,
    ]);
  });

  it("stores an explicit choice when toggled", () => {
    const { result } = renderHookWithProviders(() =>
      useBuiltInCardFields(storageKey, TIMESERIES_CARD_BUILT_IN_FIELDS)
    );

    act(() => result.current.toggleBuiltInField(CARD_SECTION_KEYS.trend));
    act(() => result.current.toggleBuiltInField(RULE_DETAIL_KEYS.description));

    expect(result.current.visibleBuiltInFields).not.toContain(CARD_SECTION_KEYS.trend);
    expect(result.current.visibleBuiltInFields).toContain(RULE_DETAIL_KEYS.description);
    expect(readStoredCardFieldChoices(storageKey)).toEqual({
      [CARD_SECTION_KEYS.trend]: false,
      [RULE_DETAIL_KEYS.description]: true,
    });

    act(() => result.current.toggleBuiltInField(CARD_SECTION_KEYS.trend));
    expect(readStoredCardFieldChoices(storageKey)[CARD_SECTION_KEYS.trend]).toBe(true);
  });

  it("ignores keys that aren't one of its fields", () => {
    const { result } = renderHookWithProviders(() =>
      useBuiltInCardFields(storageKey, RULE_DETAIL_FIELDS)
    );

    act(() => result.current.toggleBuiltInField(CARD_SECTION_KEYS.trend));

    expect(readStoredCardFieldChoices(storageKey)).toEqual({});
  });

  it("updates every hook reading the same storage key", () => {
    const card = renderHookWithProviders(() =>
      useBuiltInCardFields(storageKey, TIMESERIES_CARD_BUILT_IN_FIELDS)
    );
    const sidebar = renderHookWithProviders(() =>
      useBuiltInCardFields(storageKey, RULE_DETAIL_FIELDS)
    );
    const otherView = renderHookWithProviders(() =>
      useBuiltInCardFields("timeseries-card-fields:other/View@v1", RULE_DETAIL_FIELDS)
    );

    act(() => card.result.current.toggleBuiltInField(RULE_DETAIL_KEYS.basis));

    expect(sidebar.result.current.visibleBuiltInFields).toEqual([
      RULE_DETAIL_KEYS.documentReference,
    ]);
    expect(otherView.result.current.visibleBuiltInFields).toEqual([
      RULE_DETAIL_KEYS.basis,
      RULE_DETAIL_KEYS.documentReference,
    ]);
  });

  it("re-reads the choices when the storage key changes", () => {
    const otherKey = "timeseries-card-fields:custom/Series@v2";
    writeStoredCardFieldChoices(otherKey, { [RULE_DETAIL_KEYS.basis]: false });

    const { result, rerender } = renderHookWithProviders(
      ({ key }) => useBuiltInCardFields(key, RULE_DETAIL_FIELDS),
      { initialProps: { key: storageKey } }
    );
    expect(result.current.visibleBuiltInFields).toContain(RULE_DETAIL_KEYS.basis);

    rerender({ key: otherKey });

    expect(result.current.visibleBuiltInFields).toEqual([RULE_DETAIL_KEYS.documentReference]);
  });

  it("has no visible fields without field definitions", () => {
    const { result } = renderHookWithProviders(() => useBuiltInCardFields(storageKey));
    expect(result.current.visibleBuiltInFields).toEqual([]);
  });
});

describe("useTimeSeriesCardFieldStorageKey", () => {
  it("keys the time series card fields by the configured view", () => {
    const { result } = renderHookWithProviders(() => useTimeSeriesCardFieldStorageKey());
    expect(result.current).toBe("timeseries-card-fields:cdf_cdm/CogniteTimeSeries");
  });
});

describe("useAssetCardFieldStorageKey", () => {
  it("keys the asset card fields by the configured view, whatever its version", () => {
    const { result } = renderHookWithProviders(() => useAssetCardFieldStorageKey());
    expect(result.current).toBe("asset-card-fields:cdf_cdm/CogniteAsset");
  });
});

describe("useBuiltInCardFields across view versions", () => {
  beforeEach(() => {
    localStorage.clear();
  });

  it("uses the choices saved for the previous version of the view when the current key has none", () => {
    writeStoredCardFieldChoices("timeseries-card-fields:cdf_cdm/CogniteTimeSeries@v1", {
      [RULE_DETAIL_KEYS.units]: true,
      [RULE_DETAIL_KEYS.basis]: false,
    });
    const { result } = renderHookWithProviders(() =>
      useBuiltInCardFields(
        "timeseries-card-fields:cdf_cdm/CogniteTimeSeries@v2",
        TIMESERIES_CARD_BUILT_IN_FIELDS
      )
    );
    expect(result.current.visibleBuiltInFields).toContain(RULE_DETAIL_KEYS.units);
    expect(result.current.visibleBuiltInFields).not.toContain(RULE_DETAIL_KEYS.basis);
  });

  it("reads the per-version choices saved before 1.3.1 through the version-less key", () => {
    writeStoredCardFieldChoices("timeseries-card-fields:cdf_cdm/CogniteTimeSeries@v1", {
      [RULE_DETAIL_KEYS.basis]: false,
    });
    const { result } = renderHookWithProviders(() =>
      useBuiltInCardFields("timeseries-card-fields:cdf_cdm/CogniteTimeSeries", RULE_DETAIL_FIELDS)
    );
    expect(result.current.visibleBuiltInFields).toEqual([RULE_DETAIL_KEYS.documentReference]);
  });

  it("prefers the choices of the current key", () => {
    writeStoredCardFieldChoices("asset-card-fields:sp/Asset@v1", {
      [RULE_DETAIL_KEYS.units]: true,
    });
    writeStoredCardFieldChoices("asset-card-fields:sp/Asset@v2", {
      [RULE_DETAIL_KEYS.units]: false,
    });
    const { result } = renderHookWithProviders(() =>
      useBuiltInCardFields("asset-card-fields:sp/Asset@v2", TIMESERIES_CARD_BUILT_IN_FIELDS)
    );
    expect(result.current.visibleBuiltInFields).not.toContain(RULE_DETAIL_KEYS.units);
  });

  it("falls back to the default key's choices", () => {
    writeStoredCardFieldChoices("asset-card-fields:default", { [RULE_DETAIL_KEYS.units]: true });
    const { result } = renderHookWithProviders(() =>
      useBuiltInCardFields("asset-card-fields:sp/Asset@v1", TIMESERIES_CARD_BUILT_IN_FIELDS)
    );
    expect(result.current.visibleBuiltInFields).toContain(RULE_DETAIL_KEYS.units);
  });
});
