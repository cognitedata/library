const DECLINED_PREFIX = "bp_updates_declined_";

const storageKey = (project: string, blueprintId: string) =>
  `${DECLINED_PREFIX}${project}_${blueprintId}`;

/**
 * The changes the user declined on this blueprint, as row ids (see `updateRowId`). They stay
 * listed in the Updates tab, without counting as new, until CDF and the blueprint match.
 */
export function readDeclinedUpdates(project: string, blueprintId: string): Set<string> {
  try {
    const raw = localStorage.getItem(storageKey(project, blueprintId));
    const parsed: unknown = raw ? JSON.parse(raw) : [];
    return new Set(
      Array.isArray(parsed) ? parsed.filter((id): id is string => typeof id === "string") : []
    );
  } catch {
    return new Set();
  }
}

export function writeDeclinedUpdates(
  project: string,
  blueprintId: string,
  declined: ReadonlySet<string>
): void {
  try {
    if (declined.size === 0) localStorage.removeItem(storageKey(project, blueprintId));
    else
      localStorage.setItem(storageKey(project, blueprintId), JSON.stringify([...declined].sort()));
  } catch {
    /* ignore quota */
  }
}

/**
 * Drops the declined changes that are no longer found, so the list doesn't grow forever. Returns
 * `declined` itself when nothing was dropped. `unread` says which ids could not be looked for in
 * the check (a sheet that couldn't be read): they are kept.
 */
export function pruneDeclinedUpdates(
  declined: ReadonlySet<string>,
  found: ReadonlySet<string>,
  unread: (id: string) => boolean = () => false
): ReadonlySet<string> {
  const kept = [...declined].filter((id) => found.has(id) || unread(id));
  return kept.length === declined.size ? declined : new Set(kept);
}
