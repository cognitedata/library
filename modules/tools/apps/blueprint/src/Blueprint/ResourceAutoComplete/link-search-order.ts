/** Ordering and de-duplication of link-search matches (pure, no CDF access). */

/** `space:externalId`, the identity of one instance. */
export const instanceKey = (space: string | undefined, externalId: string) =>
  `${space ?? ""}:${externalId}`;

export type SearchableFields = {
  name?: string;
  externalId?: string;
  aliases?: readonly string[];
  description?: string;
};

/** 0 exact, 1 starts with, 2 contains (name, external id, alias), 3 contains in description, 4 other. */
export type MatchRank = 0 | 1 | 2 | 3 | 4;

const norm = (value: string | undefined) => (value ?? "").trim().toLowerCase();

const tokensOf = (query: string) => norm(query).split(/\s+/).filter(Boolean);

export function matchRank(query: string, fields: SearchableFields): MatchRank {
  const q = norm(query);
  if (!q) return 4;
  const titles = [fields.name, fields.externalId, ...(fields.aliases ?? [])]
    .map(norm)
    .filter(Boolean);
  if (titles.some((title) => title === q)) return 0;
  if (titles.some((title) => title.startsWith(q))) return 1;
  if (titles.some((title) => title.includes(q))) return 2;
  if (norm(fields.description).includes(q)) return 3;
  return 4;
}

/** True when every word of the query appears somewhere in the record (for locally merged matches). */
export function matchesQueryLocally(query: string, fields: SearchableFields): boolean {
  const tokens = tokensOf(query);
  if (tokens.length === 0) return false;
  const haystack = [fields.name, fields.externalId, fields.description, ...(fields.aliases ?? [])]
    .map(norm)
    .join("\n");
  return tokens.every((token) => haystack.includes(token));
}

const filled = (value: unknown): number => {
  if (value === null || value === undefined) return 0;
  if (typeof value === "string") return value.trim() ? 1 : 0;
  if (Array.isArray(value)) return value.length > 0 ? 1 : 0;
  return 1;
};

const richness = (instance: object) =>
  Object.values(instance as Record<string, unknown>).reduce<number>(
    (sum, value) => sum + filled(value),
    0
  );

/**
 * One record per space AND external id. When copies differ, the one with more filled fields wins
 * (first on a tie). Records are never merged by name, nor across spaces or external ids.
 */
export function dedupeInstances<T extends { externalId: string; space: string }>(
  instances: T[]
): T[] {
  const byKey = new Map<string, number>();
  const result: T[] = [];
  for (const instance of instances) {
    const key = instanceKey(instance.space, instance.externalId);
    const at = byKey.get(key);
    if (at === undefined) {
      byKey.set(key, result.length);
      result.push(instance);
    } else if (richness(instance) > richness(result[at])) {
      result[at] = instance;
    }
  }
  return result;
}

/** 0 on this sheet, 1 on the blueprint or tagged, 2 not used. */
export type UsageGroup = 0 | 1 | 2;

/**
 * Stable order: used on this sheet, then used elsewhere / tagged, then the rest; inside each group
 * best match first, with the incoming (CDF relevance) order as the tiebreak.
 */
export function orderMatches<T>(
  items: T[],
  group: (item: T) => UsageGroup,
  rank: (item: T) => MatchRank
): T[] {
  return items
    .map((item, order) => ({ item, order, group: group(item), rank: rank(item) }))
    .sort((a, b) => a.group - b.group || a.rank - b.rank || a.order - b.order)
    .map(({ item }) => item);
}
