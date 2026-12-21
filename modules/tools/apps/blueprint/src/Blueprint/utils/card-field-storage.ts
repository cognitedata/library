export type CardFieldStoragePrefix =
  | "asset-card-fields"
  | "timeseries-card-fields"
  | "file-inspector-fields"
  | "relation-card-columns";

export type ViewReference = {
  space: string;
  externalId: string;
  version: string;
};

/** A view as card storage keys see it: the version is ignored. */
export type ViewIdentity = Pick<ViewReference, "space" | "externalId"> & { version?: string };

/** Relation card columns of a view; the same key for every version of the view. */
export function buildRelationCardColumnStorageKey(view: ViewIdentity): string {
  return buildViewCardFieldStorageKey("relation-card-columns", view);
}

/**
 * `<prefix>:<space>/<externalId>`: one key for every version of the view, so choices survive a
 * view upgrade.
 */
export function buildViewCardFieldStorageKey(
  prefix: CardFieldStoragePrefix,
  view: ViewIdentity
): string {
  return `${prefix}:${view.space}/${view.externalId}`;
}

function readFromStorage<T>(
  store: Storage,
  storageKey: string,
  parse: (raw: string | null) => T | null
): T | null {
  try {
    return parse(store.getItem(storageKey));
  } catch {
    return null;
  }
}

/**
 * Explicit on/off choices for every field of a card: view properties, sections and rule details.
 * A key that is missing uses its default. Property identifiers never contain ":"; built-in keys
 * (`section:…`, `rule:…`) always do, so both live in one map.
 */
export type CardFieldChoices = Record<string, boolean>;

/** True for a view property key, false for a section or rule detail key. */
export function isPropertyCardFieldKey(key: string): boolean {
  return !key.includes(":");
}

/**
 * The time series card's description. Saved property lists from before 1.3.1 often omit it while
 * its block still showed, so a list without it does not mean hidden.
 */
export const TIMESERIES_CARD_DESCRIPTION_VISIBLE_CHOICE = "description";

/**
 * Choices live next to the old property list instead of inside it: older app versions render
 * every key in that list as a property row.
 */
export function buildCardFieldChoicesStorageKey(storageKey: string): string {
  return `${storageKey}#choices`;
}

function parseStoredChoices(raw: string | null): CardFieldChoices | null {
  if (!raw) return null;
  try {
    const parsed = JSON.parse(raw) as unknown;
    if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) return null;
    const choices: CardFieldChoices = {};
    for (const [key, value] of Object.entries(parsed)) {
      if (typeof value === "boolean") choices[key] = value;
    }
    return choices;
  } catch {
    return null;
  }
}

function readChoicesAt(choicesKey: string): CardFieldChoices | null {
  return (
    readFromStorage(localStorage, choicesKey, parseStoredChoices) ??
    readFromStorage(sessionStorage, choicesKey, parseStoredChoices)
  );
}

export function readStoredCardFieldChoices(storageKey: string): CardFieldChoices {
  return readChoicesAt(buildCardFieldChoicesStorageKey(storageKey)) ?? {};
}

/**
 * Choices for `storageKey`; when that key has none, falls back to the card's default key.
 */
export function readCardFieldChoicesWithFallback(storageKey: string): CardFieldChoices {
  const own = readStoredCardFieldChoices(storageKey);
  if (Object.keys(own).length > 0) return own;
  const prefix = storageKey.slice(0, storageKey.indexOf(":"));
  const found = readChoicesAt(buildCardFieldChoicesStorageKey(`${prefix}:default`));
  return found && Object.keys(found).length > 0 ? found : own;
}

type CardFieldChoicesListener = (storageKey: string, choices: CardFieldChoices) => void;

const choicesListeners = new Set<CardFieldChoicesListener>();

/**
 * Calls `onChange` whenever choices for `storageKey` are written: by any card on the page, or in
 * another tab (the browser's `storage` event), so every open card shows the same fields.
 */
export function subscribeToCardFieldChoices(
  storageKey: string,
  onChange: (choices: CardFieldChoices) => void
): () => void {
  const listener: CardFieldChoicesListener = (changedKey, choices) => {
    if (changedKey === storageKey) onChange(choices);
  };
  choicesListeners.add(listener);
  const choicesKey = buildCardFieldChoicesStorageKey(storageKey);
  const onStorage = (event: StorageEvent) => {
    if (event.key !== choicesKey) return;
    onChange(parseStoredChoices(event.newValue) ?? {});
  };
  if (typeof window !== "undefined") window.addEventListener("storage", onStorage);
  return () => {
    choicesListeners.delete(listener);
    if (typeof window !== "undefined") window.removeEventListener("storage", onStorage);
  };
}

/** Listeners get the new choices even when the browser refuses to store them. */
export function writeStoredCardFieldChoices(storageKey: string, choices: CardFieldChoices): void {
  const choicesKey = buildCardFieldChoicesStorageKey(storageKey);
  const payload = JSON.stringify(choices);
  if (!tryPersistFields(localStorage, choicesKey, payload)) {
    tryPersistFields(sessionStorage, choicesKey, payload);
    // The local copy is read first; a stale one would win over what was just chosen.
    try {
      localStorage.removeItem(choicesKey);
    } catch {
      // Storage unavailable.
    }
  }
  for (const listener of [...choicesListeners]) {
    listener(storageKey, choices);
  }
}

/** Merge field lists in order, dropping duplicates. */
export function mergeCardFieldLists(...lists: ReadonlyArray<string>[]): string[] {
  const result: string[] = [];
  const seen = new Set<string>();
  for (const list of lists) {
    for (const key of list) {
      if (key && !seen.has(key)) {
        seen.add(key);
        result.push(key);
      }
    }
  }
  return result;
}

function tryPersistFields(store: Storage, storageKey: string, payload: string): boolean {
  try {
    store.setItem(storageKey, payload);
    return true;
  } catch {
    return false;
  }
}

export function safeLocalStorageSetItem(key: string, value: string): void {
  try {
    localStorage.setItem(key, value);
  } catch {
    // Quota exceeded or storage unavailable.
  }
}

/** Instance bookkeeping, never a card field. `id` is the numeric id `extractInstanceProps` adds. */
const INSTANCE_META_SKIP_KEYS = new Set([
  "id",
  "space",
  "externalId",
  "version",
  "instanceType",
  "createdTime",
  "lastUpdatedTime",
  "deletedTime",
]);

/** Union view schema identifiers with keys present on a loaded instance record. */
export function unionCardFieldKeys(
  viewPropertyIdentifiers: string[],
  instanceRecord: Record<string, unknown> | null | undefined,
  extraKeys: string[] = [],
  excludeKeys: ReadonlySet<string> = new Set()
): string[] {
  const keys = new Set<string>(extraKeys.filter((key) => !excludeKeys.has(key)));
  for (const key of viewPropertyIdentifiers) {
    if (key && !excludeKeys.has(key)) keys.add(key);
  }
  if (instanceRecord) {
    for (const key of Object.keys(instanceRecord)) {
      if (!INSTANCE_META_SKIP_KEYS.has(key) && !excludeKeys.has(key)) keys.add(key);
    }
  }
  return Array.from(keys).sort((a, b) => a.localeCompare(b));
}
