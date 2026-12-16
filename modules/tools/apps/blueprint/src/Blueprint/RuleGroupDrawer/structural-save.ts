/**
 * Helpers for the drawer's structural saves: a queue of callers waiting for a save to be
 * confirmed, and the rule graph edits that put an item back when its save did not go through.
 */

import type {
  BlueprintDefinition,
  Rule,
  RuleBundle,
  RuleGroup,
  RuleOutput,
} from "@/Blueprint/typings";

type Waiter = { seq: number; resolve: () => void; reject: (error: Error) => void };

/**
 * Callers waiting for the save that includes their change (by sequence number). A later save that
 * covers a sequence settles every earlier waiter too.
 */
export class StructuralSaveWaiters {
  private waiters: Waiter[] = [];

  /** Settles when a save covering `seq` is confirmed; rejects when it fails or is refused. */
  wait(seq: number): Promise<void> {
    const promise = new Promise<void>((resolve, reject) => {
      this.waiters.push({ seq, resolve, reject });
    });
    // Callers that ignore the result must not raise an unhandled rejection.
    promise.catch(() => undefined);
    return promise;
  }

  /** Returns how many waiters were settled. */
  settle(upToSeq: number, error?: Error): number {
    const settled = this.waiters.filter((w) => w.seq <= upToSeq);
    this.waiters = this.waiters.filter((w) => w.seq > upToSeq);
    for (const waiter of settled) {
      if (error) waiter.reject(error);
      else waiter.resolve();
    }
    return settled.length;
  }

  get size(): number {
    return this.waiters.length;
  }
}

/**
 * The page's change counter, registered by BlueprintPage. A drawer save notes the counter when it
 * starts (`drawerSaveStartSeq`), so the page confirms its local draft for that change number and
 * not for edits made while the save ran.
 */
export const pageChangeSeqSource = { current: null as (() => number) | null };
export const drawerSaveStartSeq = new WeakMap<object, number>();

/** `latest` ordered like `before`; entries only `before` has (and `restore` allows) come back in place. */
function restoreInOrder<T extends { id: string }>(
  before: readonly T[],
  latest: readonly T[],
  restore: ReadonlySet<string>
): T[] {
  const latestById = new Map(latest.map((item) => [item.id, item]));
  const out: T[] = [];
  for (const item of before) {
    const now = latestById.get(item.id);
    if (now) {
      out.push(now);
      latestById.delete(item.id);
    } else if (restore.has(item.id)) {
      out.push(item);
    }
  }
  return [...out, ...latestById.values()];
}

/**
 * Puts removed groups and bundles back into `latest` at their old positions: their bundle
 * membership and their shape assignments too. Whatever else changed since stays.
 */
export function restoreRemovedRuleGraph(
  before: BlueprintDefinition,
  latest: BlueprintDefinition,
  removed: { groupIds?: Iterable<string>; bundleIds?: Iterable<string> }
): BlueprintDefinition {
  const groupIds = new Set(removed.groupIds ?? []);
  const bundleIds = new Set(removed.bundleIds ?? []);
  const ruleGroups = restoreInOrder(before.ruleGroups ?? [], latest.ruleGroups ?? [], groupIds);
  const presentGroupIds = new Set(ruleGroups.map((g) => g.id));
  const beforeBundles = new Map((before.ruleBundles ?? []).map((b) => [b.id, b]));
  const ruleBundles: RuleBundle[] = restoreInOrder(
    before.ruleBundles ?? [],
    latest.ruleBundles ?? [],
    bundleIds
  ).map((bundle) => {
    const was = beforeBundles.get(bundle.id);
    if (!was) return bundle;
    const have = new Set(bundle.ruleGroupIds ?? []);
    const wasIds = (was.ruleGroupIds ?? []).filter(
      (id) => (have.has(id) || groupIds.has(id)) && presentGroupIds.has(id)
    );
    const ids = [...wasIds, ...(bundle.ruleGroupIds ?? []).filter((id) => !wasIds.includes(id))];
    return ids.length === (bundle.ruleGroupIds ?? []).length &&
      ids.every((id, i) => id === bundle.ruleGroupIds?.[i])
      ? bundle
      : { ...bundle, ruleGroupIds: ids };
  });
  const shapeRuleGroups: Record<string, string[]> = { ...(latest.shapeRuleGroups ?? {}) };
  for (const [shapeKey, ids] of Object.entries(before.shapeRuleGroups ?? {})) {
    const back = (ids ?? []).filter((id) => groupIds.has(id));
    if (back.length === 0) continue;
    const now = shapeRuleGroups[shapeKey] ?? [];
    shapeRuleGroups[shapeKey] = [...now, ...back.filter((id) => !now.includes(id))];
  }
  return { ...latest, ruleGroups, ruleBundles, shapeRuleGroups };
}

/** Takes an import back out: the added groups and bundle, with their memberships and assignments. */
export function withdrawImportedRuleGraph(
  latest: BlueprintDefinition,
  added: { groupIds?: Iterable<string>; bundleId?: string }
): BlueprintDefinition {
  const groupIds = new Set(added.groupIds ?? []);
  const shapeRuleGroups: Record<string, string[]> = {};
  for (const [shapeKey, ids] of Object.entries(latest.shapeRuleGroups ?? {})) {
    const kept = (ids ?? []).filter((id) => !groupIds.has(id));
    if (kept.length > 0) shapeRuleGroups[shapeKey] = kept;
  }
  return {
    ...latest,
    ruleGroups: (latest.ruleGroups ?? []).filter((g) => !groupIds.has(g.id)),
    ruleBundles: (latest.ruleBundles ?? [])
      .filter((b) => b.id !== added.bundleId)
      .map((b) => ({
        ...b,
        ruleGroupIds: (b.ruleGroupIds ?? []).filter((id) => !groupIds.has(id)),
      })),
    shapeRuleGroups,
  };
}

/** Puts removed rules back into one group at their old positions. */
export function restoreRemovedRules(
  before: RuleGroup,
  latest: BlueprintDefinition,
  removedRuleIds: ReadonlySet<string>
): BlueprintDefinition {
  return {
    ...latest,
    ruleGroups: (latest.ruleGroups ?? []).map((g) => {
      if (g.id !== before.id) return g;
      const rules: Rule<RuleOutput>[] = restoreInOrder(
        before.rules ?? [],
        g.rules ?? [],
        removedRuleIds
      );
      return { ...g, rules: rules.map((r, priority) => ({ ...r, priority })) };
    }),
  };
}
