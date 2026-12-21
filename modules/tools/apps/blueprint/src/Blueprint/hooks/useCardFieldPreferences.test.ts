import {
  type UseCardFieldPreferencesOptions,
  useCardFieldPreferences,
} from "@/Blueprint/hooks/useCardFieldPreferences";
import {
  CARD_SECTION_KEYS,
  TIMESERIES_CARD_BUILT_IN_FIELDS,
  isBuiltInCardFieldKey,
} from "@/Blueprint/utils/card-field-groups";
import { readStoredCardFieldChoices } from "@/Blueprint/utils/card-field-storage";
import { renderHookWithProviders } from "@/test-utils/renderWithProviders";
import { act } from "@testing-library/react";
import { beforeEach, describe, expect, it } from "vitest";

const storageKey = "asset-card-fields:sp/Pump";

function renderPrefs(options: Partial<UseCardFieldPreferencesOptions> = {}) {
  return renderHookWithProviders(() =>
    useCardFieldPreferences({
      storageKey,
      defaultFields: ["description", "type"],
      availableKeys: ["description", "type", "unit", "status"],
      availableLoaded: true,
      ...options,
    })
  );
}

describe("useCardFieldPreferences", () => {
  beforeEach(() => {
    localStorage.clear();
    sessionStorage.clear();
  });

  it("uses defaults when nothing is stored and persists explicit toggles across remounts", () => {
    const first = renderPrefs();
    expect(first.result.current.visibleFields).toEqual(["description", "type"]);

    act(() => first.result.current.toggleField("unit"));
    act(() => first.result.current.toggleField("description"));
    expect(first.result.current.visibleFields).toEqual(["type", "unit"]);
    expect(readStoredCardFieldChoices(storageKey)).toEqual({ unit: true, description: false });
    first.unmount();

    const second = renderPrefs();
    expect(second.result.current.visibleFields).toEqual(["type", "unit"]);
  });

  it("hides properties until availableKeys have loaded while keeping built-in sections", () => {
    const { result, rerender } = renderHookWithProviders(
      ({ loaded }) =>
        useCardFieldPreferences({
          storageKey,
          defaultFields: ["description", "type"],
          availableKeys: loaded ? ["description"] : [],
          availableLoaded: loaded,
          builtInFields: TIMESERIES_CARD_BUILT_IN_FIELDS,
        }),
      { initialProps: { loaded: false } }
    );
    expect(result.current.visibleFields.filter((k) => !isBuiltInCardFieldKey(k))).toEqual([]);
    expect(result.current.visibleFields).toContain(CARD_SECTION_KEYS.trend);

    rerender({ loaded: true });
    expect(result.current.visibleFields.filter((k) => !isBuiltInCardFieldKey(k))).toEqual([
      "description",
    ]);
  });
});
