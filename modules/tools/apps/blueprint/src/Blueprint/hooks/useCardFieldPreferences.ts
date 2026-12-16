import { useCallback, useEffect, useMemo, useRef, useState } from "react";

import { visibleBuiltInFieldKeys } from "@/Blueprint/hooks/useBuiltInCardFields";
import type { BuiltInCardField } from "@/Blueprint/utils/card-field-groups";
import {
  type CardFieldChoices,
  type ResolveCardFieldChoicesOptions,
  isPropertyCardFieldKey,
  readStoredCardFieldChoices,
  resolveCardFieldChoices,
  subscribeToCardFieldChoices,
  writeStoredCardFieldChoices,
} from "@/Blueprint/utils/card-field-storage";

const NO_BUILT_IN_FIELDS: readonly BuiltInCardField[] = [];
const NO_KEYS: readonly string[] = [];

export type UseCardFieldPreferencesOptions = {
  /** Version-less key (`buildViewCardFieldStorageKey`); older per-version keys are read too. */
  storageKey: string;
  /** Older keys whose saved property list is used when nothing newer exists. */
  legacyStorageKeys?: readonly string[];
  /** Properties shown until the user hides them, in display order. */
  defaultFields: readonly string[];
  /** Properties the card can show right now; nothing else is listed as visible. */
  availableKeys: readonly string[];
  /** False while `availableKeys` is still loading: no property is shown yet (built-ins are). */
  availableLoaded: boolean;
  /** Sections and rule details the card can show, with their defaults. */
  builtInFields?: readonly BuiltInCardField[];
  /** Hiding a property is refused when fewer than this many would stay visible. */
  minVisibleProperties?: number;
  /** Defaults an old saved property list could leave out while they still showed. */
  legacyListOptionalKeys?: readonly string[];
  /**
   * False while the inputs choices depend on are still loading (the deployment's default fields,
   * the card's fields). Until then nothing is migrated or written and every field is blocked, so a
   * default can't be recorded as hidden from built-in defaults. Defaults to `availableLoaded`.
   */
  ready?: boolean;
};

export type UseCardFieldPreferencesResult = {
  /** Visible view properties in display order, then the visible built-in fields. */
  visibleFields: string[];
  toggleField: (key: string) => void;
  /** Why `key` can't be toggled right now (e.g. the last visible column); none = it can. */
  isToggleBlocked: (key: string) => string | undefined;
  showPicker: boolean;
  setShowPicker: (open: boolean) => void;
};

function minVisibleReason(min: number): string {
  return min === 1
    ? "At least one column must stay visible"
    : `At least ${min} columns must stay visible`;
}

function sameChoices(a: CardFieldChoices, b: CardFieldChoices): boolean {
  return JSON.stringify(a) === JSON.stringify(b);
}

/**
 * Visible properties: the defaults not turned off, in default order, then the properties turned
 * on, in the order they were turned on; only those in `availableKeys`.
 */
function visiblePropertyKeys(
  choices: CardFieldChoices,
  defaultFields: readonly string[],
  availableKeys: readonly string[]
): string[] {
  const available = new Set(availableKeys);
  const result: string[] = [];
  const seen = new Set<string>();
  const add = (key: string) => {
    if (!seen.has(key) && available.has(key) && isPropertyCardFieldKey(key)) {
      seen.add(key);
      result.push(key);
    }
  };
  for (const key of defaultFields) {
    if (choices[key] !== false) add(key);
  }
  for (const [key, on] of Object.entries(choices)) {
    if (on) add(key);
  }
  return result;
}

/**
 * Which fields a card shows. Every field is an explicit on/off choice in `<storageKey>#choices`;
 * a field without one uses its default. Every hook on the same storage key updates together.
 */
export function useCardFieldPreferences({
  storageKey,
  legacyStorageKeys = NO_KEYS,
  defaultFields,
  availableKeys,
  availableLoaded,
  builtInFields = NO_BUILT_IN_FIELDS,
  minVisibleProperties = 0,
  legacyListOptionalKeys = NO_KEYS,
  ready = availableLoaded,
}: UseCardFieldPreferencesOptions): UseCardFieldPreferencesResult {
  const resolveOptions: ResolveCardFieldChoicesOptions = {
    storageKey,
    legacyStorageKeys,
    defaultFields,
    legacyListOptionalKeys,
  };
  const resolveOptionsRef = useRef(resolveOptions);
  resolveOptionsRef.current = resolveOptions;
  const legacyKeysSignature = legacyStorageKeys.join("\0");

  const [state, setState] = useState(() => ({
    key: storageKey,
    choices: resolveCardFieldChoices(resolveOptions).choices,
  }));
  let choices = state.choices;
  if (state.key !== storageKey) {
    choices = resolveCardFieldChoices(resolveOptions).choices;
    setState({ key: storageKey, choices });
  }
  const choicesRef = useRef(choices);
  choicesRef.current = choices;

  const [showPicker, setShowPicker] = useState(false);

  useEffect(() => {
    const unsubscribe = subscribeToCardFieldChoices(storageKey, (next) =>
      setState({ key: storageKey, choices: next })
    );
    // Picks up a write that landed between render and subscribing, and stores an old saved list
    // as choices once: only when the defaults it is compared with are the deployment's own.
    const resolved = resolveCardFieldChoices(resolveOptionsRef.current);
    if (resolved.migrated && ready) {
      writeStoredCardFieldChoices(storageKey, resolved.choices);
    } else if (!sameChoices(resolved.choices, choicesRef.current)) {
      setState({ key: storageKey, choices: resolved.choices });
    }
    return unsubscribe;
  }, [storageKey, legacyKeysSignature, ready]);

  const defaultsSignature = defaultFields.join("\0");
  const availableSignature = availableKeys.join("\0");
  const visibleProperties = useMemo(
    () => (availableLoaded ? visiblePropertyKeys(choices, defaultFields, availableKeys) : []),
    [choices, defaultsSignature, availableSignature, availableLoaded]
  );
  const visibleBuiltIns = useMemo(
    () => visibleBuiltInFieldKeys(builtInFields, choices),
    [builtInFields, choices]
  );
  const visibleFields = useMemo(
    () =>
      visibleBuiltIns.length > 0 ? [...visibleProperties, ...visibleBuiltIns] : visibleProperties,
    [visibleProperties, visibleBuiltIns]
  );

  const isToggleBlocked = useCallback(
    (key: string): string | undefined => {
      if (!ready) return "Loading fields…";
      if (minVisibleProperties <= 0 || !visibleProperties.includes(key)) return undefined;
      return visibleProperties.length - 1 < minVisibleProperties
        ? minVisibleReason(minVisibleProperties)
        : undefined;
    },
    [minVisibleProperties, visibleProperties, ready]
  );

  const toggleField = useCallback(
    (key: string) => {
      if (!ready) return;
      // From storage, not from this card's copy: another tab may have changed other fields since.
      const stored = readStoredCardFieldChoices(storageKey);
      const current = Object.keys(stored).length > 0 ? stored : choicesRef.current;
      const builtIn = builtInFields.find((field) => field.key === key);
      if (builtIn) {
        const visible = current[key] ?? builtIn.defaultVisible;
        writeStoredCardFieldChoices(storageKey, { ...current, [key]: !visible });
        return;
      }
      if (!isPropertyCardFieldKey(key) || isToggleBlocked(key)) return;
      const visible = current[key] ?? defaultFields.includes(key);
      const next = { ...current };
      // Re-adding the key keeps the properties turned on in the order they were turned on.
      delete next[key];
      next[key] = !visible;
      writeStoredCardFieldChoices(storageKey, next);
    },
    [builtInFields, defaultsSignature, isToggleBlocked, storageKey, ready]
  );

  return { visibleFields, toggleField, isToggleBlocked, showPicker, setShowPicker };
}
