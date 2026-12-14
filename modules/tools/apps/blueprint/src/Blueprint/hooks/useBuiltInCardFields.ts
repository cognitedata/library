import { useCallback, useEffect, useMemo, useRef, useState } from "react";

import { resolvedAppView } from "@/Blueprint/service/app-settings.service";
import type { BuiltInCardField } from "@/Blueprint/utils/card-field-groups";
import {
  type CardFieldChoices,
  buildViewCardFieldStorageKey,
  readCardFieldChoicesWithFallback,
  subscribeToCardFieldChoices,
  writeStoredCardFieldChoices,
} from "@/Blueprint/utils/card-field-storage";
import { useAppConfig } from "@/contexts/AppConfigContext";

const NO_BUILT_IN_FIELDS: readonly BuiltInCardField[] = [];

export type UseBuiltInCardFieldsResult = {
  /** Keys of the visible sections / rule details, in `fields` order. */
  visibleBuiltInFields: string[];
  toggleBuiltInField: (key: string) => void;
};

/** Keys of the visible sections / rule details, in `fields` order. */
export function visibleBuiltInFieldKeys(
  fields: readonly BuiltInCardField[],
  choices: CardFieldChoices
): string[] {
  return fields.filter((field) => choices[field.key] ?? field.defaultVisible).map((f) => f.key);
}

/** Sections and rule details a card shows. Every hook on the same storage key updates together. */
export function useBuiltInCardFields(
  storageKey: string,
  fields: readonly BuiltInCardField[] = NO_BUILT_IN_FIELDS
): UseBuiltInCardFieldsResult {
  const [choices, setChoices] = useState(() => readCardFieldChoicesWithFallback(storageKey));
  const choicesKeyRef = useRef(storageKey);

  useEffect(() => {
    if (choicesKeyRef.current !== storageKey) {
      choicesKeyRef.current = storageKey;
      setChoices(readCardFieldChoicesWithFallback(storageKey));
    }
    return subscribeToCardFieldChoices(storageKey, setChoices);
  }, [storageKey]);

  const visibleBuiltInFields = useMemo(
    () => visibleBuiltInFieldKeys(fields, choices),
    [fields, choices]
  );

  const toggleBuiltInField = useCallback(
    (key: string) => {
      const field = fields.find((f) => f.key === key);
      if (!field) return;
      const visible = choices[key] ?? field.defaultVisible;
      writeStoredCardFieldChoices(storageKey, { ...choices, [key]: !visible });
    },
    [fields, choices, storageKey]
  );

  return { visibleBuiltInFields, toggleBuiltInField };
}

/** Storage key of the time series card's visible fields; the sidebar's alerts read the same one. */
export function useTimeSeriesCardFieldStorageKey(): string {
  const { config } = useAppConfig();
  const view = resolvedAppView(config, "Time Series");
  return buildViewCardFieldStorageKey("timeseries-card-fields", view);
}

/**
 * Storage key of the asset card's visible fields (the card's own fallback when no view is
 * configured); the sidebar's asset alerts read the same one.
 */
export function useAssetCardFieldStorageKey(): string {
  const { config } = useAppConfig();
  const view = resolvedAppView(config, "Asset");
  return view
    ? buildViewCardFieldStorageKey("asset-card-fields", view)
    : "asset-card-fields:default";
}
