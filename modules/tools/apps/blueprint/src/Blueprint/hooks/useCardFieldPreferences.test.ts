import { act } from "@testing-library/react";
import { beforeEach, describe, expect, it, vi } from "vitest";

import {
  type UseCardFieldPreferencesOptions,
  useCardFieldPreferences,
} from "@/Blueprint/hooks/useCardFieldPreferences";
import {
  CARD_SECTION_KEYS,
  RULE_DETAIL_KEYS,
  TIMESERIES_CARD_BUILT_IN_FIELDS,
  isBuiltInCardFieldKey,
} from "@/Blueprint/utils/card-field-groups";
import {
  readStoredCardFieldChoices,
  writeStoredCardFieldChoices,
} from "@/Blueprint/utils/card-field-storage";
import { renderHookWithProviders } from "@/test-utils/renderWithProviders";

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

const propertiesOf = (fields: string[]) => fields.filter((key) => !isBuiltInCardFieldKey(key));

describe("useCardFieldPreferences", () => {
  beforeEach(() => {
    localStorage.clear();
    sessionStorage.clear();
  });

  it("uses deployment defaults when nothing is stored", () => {
    const { result } = renderPrefs();
    expect(result.current.visibleFields).toEqual(["description", "type"]);
  });

  it("shows no property until the available keys have loaded, however warm the cache", () => {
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
    expect(propertiesOf(result.current.visibleFields)).toEqual([]);
    expect(result.current.visibleFields).toContain(CARD_SECTION_KEYS.trend);

    rerender({ loaded: true });
    expect(propertiesOf(result.current.visibleFields)).toEqual(["description"]);
  });

  it("stores every toggle as an explicit choice", () => {
    const { result } = renderPrefs();

    act(() => result.current.toggleField("unit"));
    expect(result.current.visibleFields).toEqual(["description", "type", "unit"]);
    expect(readStoredCardFieldChoices(storageKey)).toEqual({ unit: true });

    act(() => result.current.toggleField("description"));
    expect(result.current.visibleFields).toEqual(["type", "unit"]);
    expect(readStoredCardFieldChoices(storageKey)).toEqual({ unit: true, description: false });
  });

  it("keeps a hidden default hidden after a remount", () => {
    const first = renderPrefs();
    act(() => first.result.current.toggleField("type"));
    first.unmount();

    const second = renderPrefs();
    expect(second.result.current.visibleFields).toEqual(["description"]);
  });

  it("lets a rule's field be hidden: it shows once, then stays hidden", () => {
    const withRule = { defaultFields: ["description", "materialGroup"] };
    const first = renderPrefs({
      ...withRule,
      availableKeys: ["description", "materialGroup"],
    });
    expect(first.result.current.visibleFields).toEqual(["description", "materialGroup"]);
    expect(first.result.current.isToggleBlocked("materialGroup")).toBeUndefined();

    act(() => first.result.current.toggleField("materialGroup"));
    expect(first.result.current.visibleFields).toEqual(["description"]);
    first.unmount();

    const second = renderPrefs({ ...withRule, availableKeys: ["description", "materialGroup"] });
    expect(second.result.current.visibleFields).toEqual(["description"]);
    act(() => second.result.current.toggleField("materialGroup"));
    expect(second.result.current.visibleFields).toEqual(["description", "materialGroup"]);
  });

  it("keeps an empty choice: hiding every property sticks", () => {
    const first = renderPrefs();
    act(() => first.result.current.toggleField("description"));
    act(() => first.result.current.toggleField("type"));
    expect(first.result.current.visibleFields).toEqual([]);
    first.unmount();

    const second = renderPrefs();
    expect(second.result.current.visibleFields).toEqual([]);
  });

  it("does not force the defaults on when none of them exist on the view", () => {
    const { result } = renderPrefs({ availableKeys: ["status"] });
    expect(result.current.visibleFields).toEqual([]);
  });

  it("lists only properties the view has now, and shows them again when they come back", () => {
    writeStoredCardFieldChoices(storageKey, { status: true });
    const { result, rerender } = renderHookWithProviders(
      ({ availableKeys }) =>
        useCardFieldPreferences({
          storageKey,
          defaultFields: ["description"],
          availableKeys,
          availableLoaded: true,
        }),
      { initialProps: { availableKeys: ["description"] } }
    );
    expect(result.current.visibleFields).toEqual(["description"]);

    rerender({ availableKeys: ["description", "status"] });
    expect(result.current.visibleFields).toEqual(["description", "status"]);
  });

  it("orders properties: defaults first, then the others in the order they were turned on", () => {
    const { result } = renderPrefs();
    act(() => result.current.toggleField("status"));
    act(() => result.current.toggleField("unit"));
    act(() => result.current.toggleField("description"));
    act(() => result.current.toggleField("status"));
    act(() => result.current.toggleField("status"));
    expect(result.current.visibleFields).toEqual(["type", "unit", "status"]);
  });

  describe("property lists saved before 1.3.1", () => {
    it("shows what the list showed and stores it as choices once", () => {
      localStorage.setItem(storageKey, JSON.stringify(["unit", "unit"]));
      const { result } = renderPrefs();

      expect(result.current.visibleFields).toEqual(["unit"]);
      expect(readStoredCardFieldChoices(storageKey)).toEqual({
        description: false,
        type: false,
        unit: true,
      });
      // The list stays for older app versions.
      expect(localStorage.getItem(storageKey)).toBe(JSON.stringify(["unit", "unit"]));
    });

    it("reads legacy storage keys when the primary key has nothing", () => {
      const legacyKey = "relation-card-columns:Pump";
      localStorage.setItem(legacyKey, JSON.stringify(["unit"]));
      const { result } = renderPrefs({ legacyStorageKeys: [legacyKey] });
      expect(result.current.visibleFields).toEqual(["unit"]);
    });

    it("lets choices saved next to the list win over it", () => {
      localStorage.setItem(storageKey, JSON.stringify(["unit"]));
      writeStoredCardFieldChoices(storageKey, { description: true });
      const { result } = renderPrefs({ legacyListOptionalKeys: ["description"] });
      expect(result.current.visibleFields).toEqual(["description", "unit"]);
    });

    it("leaves optional keys at their default when the list omits them", () => {
      localStorage.setItem(storageKey, JSON.stringify(["unit"]));
      const { result } = renderPrefs({ legacyListOptionalKeys: ["description"] });
      expect(result.current.visibleFields).toEqual(["description", "unit"]);
    });

    it("does not migrate again once a property choice exists", () => {
      writeStoredCardFieldChoices(storageKey, { status: true });
      localStorage.setItem(storageKey, JSON.stringify(["unit"]));
      const { result } = renderPrefs();
      expect(result.current.visibleFields).toEqual(["description", "type", "status"]);
    });
  });

  describe("when the view version changes", () => {
    it("keeps the choices saved under the old per-version key", () => {
      writeStoredCardFieldChoices(`${storageKey}@v1`, { type: false, status: true });
      const { result } = renderPrefs();
      expect(result.current.visibleFields).toEqual(["description", "status"]);
    });

    it("keeps a property list saved under the newest old per-version key", () => {
      localStorage.setItem(`${storageKey}@v1`, JSON.stringify(["status"]));
      localStorage.setItem(`${storageKey}@v2`, JSON.stringify(["unit"]));
      const { result } = renderPrefs();
      expect(result.current.visibleFields).toEqual(["unit"]);
    });
  });

  it("updates every card open on the same storage key", () => {
    const first = renderPrefs();
    const second = renderPrefs();

    act(() => first.result.current.toggleField("unit"));
    expect(second.result.current.visibleFields).toEqual(["description", "type", "unit"]);

    // The second card's toggle builds on the first card's choice instead of overwriting it.
    act(() => second.result.current.toggleField("type"));
    expect(first.result.current.visibleFields).toEqual(["description", "unit"]);
    expect(readStoredCardFieldChoices(storageKey)).toEqual({ unit: true, type: false });
  });

  describe("minVisibleProperties", () => {
    it("refuses to hide the last visible property and says why", () => {
      const { result } = renderPrefs({ defaultFields: ["description"], minVisibleProperties: 1 });

      expect(result.current.isToggleBlocked("description")).toBe(
        "At least one column must stay visible"
      );
      expect(result.current.isToggleBlocked("unit")).toBeUndefined();
      act(() => result.current.toggleField("description"));
      expect(result.current.visibleFields).toEqual(["description"]);

      act(() => result.current.toggleField("unit"));
      expect(result.current.isToggleBlocked("description")).toBeUndefined();
      act(() => result.current.toggleField("description"));
      expect(result.current.visibleFields).toEqual(["unit"]);
    });
  });

  describe("with built-in fields", () => {
    const defaultBuiltIns = [
      CARD_SECTION_KEYS.latestValue,
      CARD_SECTION_KEYS.trend,
      CARD_SECTION_KEYS.appliedRules,
      RULE_DETAIL_KEYS.basis,
      RULE_DETAIL_KEYS.documentReference,
    ];

    it("keeps old saved properties and shows new fields at their defaults", () => {
      localStorage.setItem(storageKey, JSON.stringify(["unit"]));
      const { result } = renderPrefs({
        defaultFields: ["description", "unit", "type"],
        builtInFields: TIMESERIES_CARD_BUILT_IN_FIELDS,
      });
      expect(result.current.visibleFields).toEqual(["unit", ...defaultBuiltIns]);
    });

    it("stores built-in choices in the same map and never touches the old list", () => {
      localStorage.setItem(storageKey, JSON.stringify(["unit"]));
      const { result } = renderPrefs({
        defaultFields: ["description"],
        builtInFields: TIMESERIES_CARD_BUILT_IN_FIELDS,
      });

      act(() => result.current.toggleField(CARD_SECTION_KEYS.trend));
      act(() => result.current.toggleField(RULE_DETAIL_KEYS.units));

      expect(result.current.visibleFields).toEqual([
        "unit",
        CARD_SECTION_KEYS.latestValue,
        CARD_SECTION_KEYS.appliedRules,
        RULE_DETAIL_KEYS.basis,
        RULE_DETAIL_KEYS.documentReference,
        RULE_DETAIL_KEYS.units,
      ]);
      expect(localStorage.getItem(storageKey)).toBe(JSON.stringify(["unit"]));
      expect(readStoredCardFieldChoices(storageKey)).toEqual({
        description: false,
        unit: true,
        [CARD_SECTION_KEYS.trend]: false,
        [RULE_DETAIL_KEYS.units]: true,
      });
    });

    it("keeps following the deployment defaults when only a built-in field was toggled", () => {
      const { result, rerender } = renderHookWithProviders(
        ({ defaultFields }) =>
          useCardFieldPreferences({
            storageKey,
            defaultFields,
            availableKeys: ["description", "type", "tags"],
            availableLoaded: true,
            builtInFields: TIMESERIES_CARD_BUILT_IN_FIELDS,
          }),
        { initialProps: { defaultFields: ["description"] } }
      );

      act(() => result.current.toggleField(CARD_SECTION_KEYS.trend));
      rerender({ defaultFields: ["type", "tags"] });

      expect(propertiesOf(result.current.visibleFields)).toEqual(["type", "tags"]);
    });

    it("lets built-in fields be turned off", () => {
      const { result } = renderPrefs({ builtInFields: TIMESERIES_CARD_BUILT_IN_FIELDS });
      act(() => result.current.toggleField(CARD_SECTION_KEYS.appliedRules));
      expect(result.current.visibleFields).toContain("description");
      expect(result.current.visibleFields).not.toContain(CARD_SECTION_KEYS.appliedRules);
    });
  });

  describe("choices stay right across tabs and while loading", () => {
    const choicesKey = `${storageKey}#choices`;

    it("follows a change made in another tab", () => {
      const { result } = renderPrefs();
      act(() => {
        const newValue = JSON.stringify({ type: false });
        localStorage.setItem(choicesKey, newValue);
        window.dispatchEvent(new StorageEvent("storage", { key: choicesKey, newValue }));
      });
      expect(result.current.visibleFields).toEqual(["description"]);
    });

    it("a toggle in a stale tab keeps the other tab's choices", () => {
      const { result } = renderPrefs();
      // Another tab hid "type"; this tab never heard about it.
      localStorage.setItem(choicesKey, JSON.stringify({ type: false }));
      act(() => result.current.toggleField("unit"));
      expect(readStoredCardFieldChoices(storageKey)).toEqual({ type: false, unit: true });
    });

    it("records nothing and blocks every field until the inputs have loaded", () => {
      localStorage.setItem(storageKey, JSON.stringify(["description"]));
      const { result, rerender } = renderHookWithProviders(
        ({ ready }) =>
          useCardFieldPreferences({
            storageKey,
            defaultFields: ["description", "type"],
            availableKeys: ["description", "type", "unit"],
            availableLoaded: true,
            ready,
          }),
        { initialProps: { ready: false } }
      );
      // The old list is not migrated against defaults that may not be the deployment's yet.
      expect(localStorage.getItem(choicesKey)).toBeNull();
      expect(result.current.isToggleBlocked("unit")).toBe("Loading fields…");
      act(() => result.current.toggleField("unit"));
      expect(localStorage.getItem(choicesKey)).toBeNull();

      rerender({ ready: true });
      expect(readStoredCardFieldChoices(storageKey)).toEqual({ type: false, description: true });
      expect(result.current.isToggleBlocked("unit")).toBeUndefined();
    });

    it("drops a stale local copy when the choice could only be kept for the session", () => {
      // A full local store: reads and removals work, writes fail.
      const items = new Map([[choicesKey, JSON.stringify({ type: true })]]);
      const fullStore = {
        getItem: (key: string) => items.get(key) ?? null,
        setItem: () => {
          throw new DOMException("full", "QuotaExceededError");
        },
        removeItem: (key: string) => void items.delete(key),
        key: (index: number) => [...items.keys()][index] ?? null,
        get length() {
          return items.size;
        },
        clear: () => items.clear(),
      };
      vi.stubGlobal("localStorage", fullStore);
      try {
        writeStoredCardFieldChoices(storageKey, { type: false });
        expect(items.has(choicesKey)).toBe(false);
        expect(readStoredCardFieldChoices(storageKey)).toEqual({ type: false });
      } finally {
        vi.unstubAllGlobals();
      }
    });
  });
});
