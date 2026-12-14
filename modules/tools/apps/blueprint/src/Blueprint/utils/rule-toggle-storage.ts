import type { User } from "@/Blueprint/typings";
import type { ToggleRuleBundle, ToggleRuleGroup } from "@/Blueprint/utils/rule-toggle-utils";

/**
 * Which rule groups, bundles and rules are switched on is view state of one user on one blueprint.
 * It lives in this browser's localStorage (no expiry, so it outlives a restart) and is never part
 * of the saved blueprint. A missing, unreadable or full store always means "everything off".
 */

const KEY_PREFIX = "blueprint.ruleToggles.v1:";
/** Storage keys of the blueprints that have a stored state, least recently used first. */
export const RULE_TOGGLES_INDEX_KEY = "blueprint.ruleToggles.v1.index";
/** The states of the most recently used blueprints are kept; older ones are dropped. */
export const MAX_STORED_RULE_TOGGLE_BLUEPRINTS = 200;
/** How many of the oldest states are dropped to make room when the browser says the store is full. */
const EVICT_ON_QUOTA = 10;

export type RuleToggleScope = {
  project: string;
  userId: string;
  blueprintExternalId: string;
};

export type RuleToggleState = {
  groups: Record<string, boolean>;
  bundles: Record<string, boolean>;
  rules: Record<string, boolean>;
  /** Epoch ms of the last write. */
  updatedAt: number;
};

/** What a blueprint's rule graph currently says; see `snapshotRuleToggles`. */
export type RuleToggleSnapshot = Pick<RuleToggleState, "groups" | "bundles" | "rules">;

/** The identity the blueprint service is created with (see ServiceProvider); undefined when unknown. */
export function ruleToggleUserId(
  user: Pick<User, "uid" | "email"> | undefined
): string | undefined {
  const id = user?.uid || user?.email;
  return id ? String(id) : undefined;
}

/** The storage scope of the open blueprint, or undefined while project, user or blueprint is unknown. */
export function ruleToggleScope(
  client: { project?: string } | undefined,
  user: Pick<User, "uid" | "email"> | undefined,
  blueprintExternalId: string | undefined
): RuleToggleScope | undefined {
  const userId = ruleToggleUserId(user);
  if (!client?.project || !userId || !blueprintExternalId) return undefined;
  return { project: client.project, userId, blueprintExternalId };
}

export function ruleToggleStorageKey(scope: RuleToggleScope): string {
  return `${KEY_PREFIX}${scope.project}:${scope.userId}:${scope.blueprintExternalId}`;
}

function getStore(): Storage | undefined {
  try {
    return typeof localStorage === "undefined" ? undefined : localStorage;
  } catch {
    return undefined;
  }
}

function readIndex(store: Storage): string[] {
  try {
    const parsed: unknown = JSON.parse(store.getItem(RULE_TOGGLES_INDEX_KEY) ?? "[]");
    return Array.isArray(parsed) ? parsed.filter((k): k is string => typeof k === "string") : [];
  } catch {
    return [];
  }
}

/** Moves `key` to the most recent place and drops the states beyond the limit. */
function touchIndex(store: Storage, key: string): void {
  const index = readIndex(store).filter((k) => k !== key);
  index.push(key);
  while (index.length > MAX_STORED_RULE_TOGGLE_BLUEPRINTS) {
    const oldest = index.shift();
    if (oldest) store.removeItem(oldest);
  }
  store.setItem(RULE_TOGGLES_INDEX_KEY, JSON.stringify(index));
}

/** Drops the `count` least recently used states other than `keep`. */
function evictOldest(store: Storage, count: number, keep: string): void {
  const index = readIndex(store);
  let dropped = 0;
  const remaining = index.filter((k) => {
    if (k === keep || dropped >= count) return true;
    store.removeItem(k);
    dropped += 1;
    return false;
  });
  store.setItem(RULE_TOGGLES_INDEX_KEY, JSON.stringify(remaining));
}

function booleanRecord(value: unknown): Record<string, boolean> {
  const out: Record<string, boolean> = {};
  if (!value || typeof value !== "object" || Array.isArray(value)) return out;
  for (const [id, on] of Object.entries(value)) {
    if (typeof on === "boolean") out[id] = on;
  }
  return out;
}

function parseState(raw: string | null): RuleToggleState | null {
  if (!raw) return null;
  try {
    const parsed: unknown = JSON.parse(raw);
    if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) return null;
    const o = parsed as Record<string, unknown>;
    return {
      groups: booleanRecord(o.groups),
      bundles: booleanRecord(o.bundles),
      rules: booleanRecord(o.rules),
      updatedAt: typeof o.updatedAt === "number" ? o.updatedAt : 0,
    };
  } catch {
    return null;
  }
}

/** The stored state of this user on this blueprint, or null (nothing stored, or it cannot be read). */
export function readRuleToggles(scope: RuleToggleScope): RuleToggleState | null {
  const store = getStore();
  if (!store) return null;
  const key = ruleToggleStorageKey(scope);
  let state: RuleToggleState | null;
  try {
    state = parseState(store.getItem(key));
  } catch {
    return null;
  }
  if (state) {
    try {
      touchIndex(store, key);
    } catch {
      // Only the recency of this entry is lost; the state itself was read.
    }
  }
  return state;
}

/** The ids of `snapshot` that `known` does not already say the same about, where `stored` holds them. */
function changedSince(
  snapshot: Record<string, boolean>,
  known: Record<string, boolean>,
  stored: Record<string, boolean> | undefined
): Record<string, boolean> {
  const changed: Record<string, boolean> = {};
  for (const [id, on] of Object.entries(snapshot)) {
    const unchanged = Object.hasOwn(known, id) && known[id] === on && stored?.[id] !== undefined;
    if (!unchanged) changed[id] = on;
  }
  return changed;
}

/**
 * Stores what `snapshot` says, on top of what was stored: ids that are not in the snapshot keep
 * their old value (a group that has not loaded yet must not lose its state), and the ones that
 * no longer exist are ignored when it is read back. With `known` (what this tab last stored or
 * loaded) only the ids that differ from it are written, so a tab whose view is out of date cannot
 * take back a switch another tab flipped meanwhile. Never throws; says whether it stored.
 */
export function writeRuleToggles(
  scope: RuleToggleScope,
  snapshot: RuleToggleSnapshot,
  known?: RuleToggleSnapshot
): boolean {
  const store = getStore();
  if (!store) return false;
  const key = ruleToggleStorageKey(scope);
  const write = (): void => {
    const prior = parseState(store.getItem(key));
    const changed = known
      ? {
          groups: changedSince(snapshot.groups, known.groups, prior?.groups),
          bundles: changedSince(snapshot.bundles, known.bundles, prior?.bundles),
          rules: changedSince(snapshot.rules, known.rules, prior?.rules),
        }
      : snapshot;
    const state: RuleToggleState = {
      groups: { ...prior?.groups, ...changed.groups },
      bundles: { ...prior?.bundles, ...changed.bundles },
      rules: { ...prior?.rules, ...changed.rules },
      updatedAt: Date.now(),
    };
    store.setItem(key, JSON.stringify(state));
    touchIndex(store, key);
  };
  try {
    write();
    return true;
  } catch {
    try {
      // Full: make room by dropping the least recently used states, then try once more.
      evictOldest(store, EVICT_ON_QUOTA, key);
      write();
      return true;
    } catch {
      // Not stored: the next open starts with everything off.
      return false;
    }
  }
}

/** What the groups, bundles and rules of a rule graph say: on unless explicitly off. */
export function snapshotRuleToggles(graph: {
  ruleGroups?: ToggleRuleGroup[];
  ruleBundles?: ToggleRuleBundle[];
}): RuleToggleSnapshot {
  const snapshot: RuleToggleSnapshot = { groups: {}, bundles: {}, rules: {} };
  for (const group of graph.ruleGroups ?? []) {
    snapshot.groups[group.id] = group.enabled !== false;
    for (const rule of group.rules ?? []) snapshot.rules[rule.id] = rule.enabled !== false;
  }
  for (const bundle of graph.ruleBundles ?? [])
    snapshot.bundles[bundle.id] = bundle.enabled !== false;
  return snapshot;
}

/** What this tab last loaded or stored of each state, by storage key. */
const knownByKey = new Map<string, RuleToggleSnapshot>();

function overlay(known: RuleToggleSnapshot | undefined, snapshot: RuleToggleSnapshot) {
  return {
    groups: { ...known?.groups, ...snapshot.groups },
    bundles: { ...known?.bundles, ...snapshot.bundles },
    rules: { ...known?.rules, ...snapshot.rules },
  };
}

/**
 * The switches of `graph` are what this tab now shows (the blueprint was just applied): later
 * stores write only what the user changes from here, not the rest of an older view.
 */
export function rememberRuleToggles(
  scope: RuleToggleScope | undefined,
  graph: { ruleGroups?: ToggleRuleGroup[]; ruleBundles?: ToggleRuleBundle[] }
): void {
  if (scope) knownByKey.set(ruleToggleStorageKey(scope), snapshotRuleToggles(graph));
}

/**
 * Stores the on/off state of `graph` for `scope`; does nothing while the scope is not known. Only
 * what differs from what this tab last loaded or stored is written (see `writeRuleToggles`).
 */
export function storeRuleToggles(
  scope: RuleToggleScope | undefined,
  graph: { ruleGroups?: ToggleRuleGroup[]; ruleBundles?: ToggleRuleBundle[] }
): void {
  if (!scope) return;
  const key = ruleToggleStorageKey(scope);
  const snapshot = snapshotRuleToggles(graph);
  const known = knownByKey.get(key);
  if (writeRuleToggles(scope, snapshot, known)) knownByKey.set(key, overlay(known, snapshot));
}

/**
 * Gives a copy of a blueprint the source's stored on/off state, under the copy's ids (`ids` maps
 * old to new; ids it does not list, such as library groups, stay as they are). Says whether it stored.
 */
export function copyRuleToggles(
  from: RuleToggleScope,
  to: RuleToggleScope,
  ids: {
    groups: ReadonlyMap<string, string>;
    bundles: ReadonlyMap<string, string>;
    rules: ReadonlyMap<string, string>;
  }
): boolean {
  const source = readRuleToggles(from);
  if (!source) return false;
  const mapped = (record: Record<string, boolean>, map: ReadonlyMap<string, string>) =>
    Object.fromEntries(Object.entries(record).map(([id, on]) => [map.get(id) ?? id, on]));
  return writeRuleToggles(to, {
    groups: mapped(source.groups, ids.groups),
    bundles: mapped(source.bundles, ids.bundles),
    rules: mapped(source.rules, ids.rules),
  });
}
