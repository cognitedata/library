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

/** @deprecated Legacy key used before view-triplet storage; read-only fallback. */
export function buildLegacyRelationCardColumnStorageKey(viewExternalId: string): string {
  return `relation-card-columns:${viewExternalId}`;
}

/**
 * `<prefix>:<space>/<externalId>`: one key for every version of the view, so choices survive a
 * view upgrade. Keys saved before 1.3.1 end in `@<version>`; they are read as a fallback.
 */
export function buildViewCardFieldStorageKey(
  prefix: CardFieldStoragePrefix,
  view: ViewIdentity
): string {
  return `${prefix}:${view.space}/${view.externalId}`;
}

/** @deprecated The per-version key used before 1.3.1; read-only fallback. */
export function buildVersionedViewCardFieldStorageKey(
  prefix: CardFieldStoragePrefix,
  view: ViewReference
): string {
  return `${buildViewCardFieldStorageKey(prefix, view)}@${view.version}`;
}

function parseStoredFieldArray(raw: string | null): string[] | null {
  if (!raw) return null;
  try {
    const parsed = JSON.parse(raw) as unknown;
    if (!Array.isArray(parsed) || parsed.length === 0) return null;
    const fields = parsed
      .map(String)
      .map((s) => s.trim())
      .filter(Boolean);
    return fields.length > 0 ? fields : null;
  } catch {
    return null;
  }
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

export function readStoredCardFields(storageKey: string): string[] | null {
  return (
    readFromStorage(localStorage, storageKey, parseStoredFieldArray) ??
    readFromStorage(sessionStorage, storageKey, parseStoredFieldArray)
  );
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

const CHOICES_SUFFIX = "#choices";

/** `storageKey` without a trailing `@<version>`. */
function versionlessStorageKey(storageKey: string): string {
  const at = storageKey.lastIndexOf("@");
  return at < 0 ? storageKey : storageKey.slice(0, at);
}

/**
 * Keys (both stores) saved for any version of the same view as `storageKey`, newest version first:
 * the per-version keys written before 1.3.1, plus the version-less key when `storageKey` has a
 * version. `kind` picks the choices keys or the property list keys.
 */
function otherVersionKeys(storageKey: string, kind: "choices" | "list"): string[] {
  const base = versionlessStorageKey(storageKey);
  const versionedPrefix = `${base}@`;
  const own = kind === "choices" ? buildCardFieldChoicesStorageKey(storageKey) : storageKey;
  const matches = (key: string) =>
    kind === "choices"
      ? key.endsWith(CHOICES_SUFFIX) && !key.slice(0, -CHOICES_SUFFIX.length).includes("#")
      : !key.includes("#");
  const keys = new Set<string>();
  for (const store of [localStorage, sessionStorage]) {
    try {
      for (let i = 0; i < store.length; i += 1) {
        const key = store.key(i);
        if (key?.startsWith(versionedPrefix) && matches(key) && key !== own) keys.add(key);
      }
    } catch {
      // Storage unavailable.
    }
  }
  const sorted = [...keys].sort((a, b) => b.localeCompare(a, undefined, { numeric: true }));
  if (base !== storageKey) {
    sorted.unshift(kind === "choices" ? buildCardFieldChoicesStorageKey(base) : base);
  }
  return sorted;
}

/**
 * Choices for `storageKey`; when that key has none, the choices saved for the newest other
 * version of the same view (keys before 1.3.1 carried the view version), then for the card's
 * default key.
 */
export function readCardFieldChoicesWithFallback(storageKey: string): CardFieldChoices {
  const own = readStoredCardFieldChoices(storageKey);
  if (Object.keys(own).length > 0) return own;
  const prefix = storageKey.slice(0, storageKey.indexOf(":"));
  const candidates = [
    ...otherVersionKeys(storageKey, "choices"),
    buildCardFieldChoicesStorageKey(`${prefix}:default`),
  ];
  for (const key of candidates) {
    const found = readChoicesAt(key);
    if (found && Object.keys(found).length > 0) return found;
  }
  return own;
}

/**
 * The property list saved before 1.3.1 (a JSON array of visible property keys), de-duplicated:
 * `storageKey` itself, then other versions of the same view (newest first), then `legacyKeys`.
 */
export function readLegacyCardFieldList(
  storageKey: string,
  legacyKeys: readonly string[] = []
): string[] | null {
  for (const key of [storageKey, ...otherVersionKeys(storageKey, "list"), ...legacyKeys]) {
    const list = readStoredCardFields(key);
    if (list) return mergeCardFieldLists(list);
  }
  return null;
}

/**
 * Choices that show what a saved property list showed: every listed key on, every default that
 * is not listed off. `optionalKeys` are defaults a list could leave out while they still showed.
 */
export function cardFieldChoicesFromLegacyList(
  list: readonly string[],
  defaultFields: readonly string[],
  optionalKeys: readonly string[] = []
): CardFieldChoices {
  const listed = new Set(list);
  const optional = new Set(optionalKeys);
  const choices: CardFieldChoices = {};
  for (const key of defaultFields) {
    if (isPropertyCardFieldKey(key) && !listed.has(key) && !optional.has(key)) {
      choices[key] = false;
    }
  }
  for (const key of list) {
    if (isPropertyCardFieldKey(key)) choices[key] = true;
  }
  return choices;
}

export type ResolveCardFieldChoicesOptions = {
  storageKey: string;
  legacyStorageKeys?: readonly string[];
  defaultFields: readonly string[];
  /** Defaults an old saved list could leave out while they still showed (see the TS card). */
  legacyListOptionalKeys?: readonly string[];
};

/**
 * A card's choices, with the property list saved before 1.3.1 turned into choices when no
 * property choice exists yet. `migrated` says the result should be written back (once).
 */
export function resolveCardFieldChoices({
  storageKey,
  legacyStorageKeys = [],
  defaultFields,
  legacyListOptionalKeys = [],
}: ResolveCardFieldChoicesOptions): { choices: CardFieldChoices; migrated: boolean } {
  const current = readCardFieldChoicesWithFallback(storageKey);
  const optional = new Set(legacyListOptionalKeys);
  const hasPropertyChoice = Object.keys(current).some(
    (key) => isPropertyCardFieldKey(key) && !optional.has(key)
  );
  if (hasPropertyChoice) return { choices: current, migrated: false };
  const list = readLegacyCardFieldList(storageKey, legacyStorageKeys);
  if (!list) return { choices: current, migrated: false };
  const fromList = cardFieldChoicesFromLegacyList(list, defaultFields, legacyListOptionalKeys);
  // Choices already saved (sections, rule details, an explicit description) win over the list.
  return { choices: { ...fromList, ...current }, migrated: true };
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

/** Relation-card column list saved before 1.3.1: any version of the view, then the view-name key. */
export function readRelationCardColumnFields(view: ViewReference): string[] | null {
  return readLegacyCardFieldList(buildRelationCardColumnStorageKey(view), [
    buildLegacyRelationCardColumnStorageKey(view.externalId),
  ]);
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

function evictOtherRelationCardColumnKeys(keepKey: string): void {
  const keysToRemove: string[] = [];
  for (let i = 0; i < localStorage.length; i += 1) {
    const key = localStorage.key(i);
    if (key?.startsWith("relation-card-columns:") && key !== keepKey) {
      keysToRemove.push(key);
    }
  }
  for (const key of keysToRemove) {
    localStorage.removeItem(key);
  }
}

function tryPersistFields(store: Storage, storageKey: string, payload: string): boolean {
  try {
    store.setItem(storageKey, payload);
    return true;
  } catch {
    return false;
  }
}

export function writeStoredCardFields(storageKey: string, fields: string[]): void {
  const payload = JSON.stringify(fields);

  if (tryPersistFields(localStorage, storageKey, payload)) return;

  if (storageKey.startsWith("relation-card-columns:")) {
    evictOtherRelationCardColumnKeys(storageKey);
    if (tryPersistFields(localStorage, storageKey, payload)) return;
  }

  tryPersistFields(sessionStorage, storageKey, payload);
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
