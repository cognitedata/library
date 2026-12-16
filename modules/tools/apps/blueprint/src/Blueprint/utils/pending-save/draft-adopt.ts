import type { BlueprintDefinition, BlueprintReference, RuleGroup } from "@/Blueprint/typings";
import type { KnownViewKinds } from "@/Blueprint/utils/blueprint-load-normalize";
import {
  type RestoreConflict,
  applyConflictChoices,
  mergeDraftsOntoServer,
} from "@/Blueprint/utils/pending-save/draft-merge";
import { SESSION_ID, adoptOrphanedDrafts } from "@/Blueprint/utils/pending-save/draft-session";
import {
  type DraftStore,
  type PendingSaveDraft,
  draftKey,
} from "@/Blueprint/utils/pending-save/draft-store";
import { isMissingBlueprint } from "@/Blueprint/utils/pending-save/missing-blueprint";
import { createLogger } from "@/utils/logger";
import { perfSpan } from "@/utils/perf";

const log = createLogger("DraftAdopt");

/** What a load found: changes of an earlier page load that are being re-applied. */
export type RestoreInfo = {
  /** The server definition the drafts were merged onto. */
  server: BlueprintDefinition;
  /** The adopted drafts, oldest first. Released once the restore is finalized. */
  drafts: PendingSaveDraft[];
  /** Items both the user and someone else changed; empty once resolved. */
  conflicts: RestoreConflict[];
  restoredCount: number;
  /** The rule views' kinds the merge compared with (resolving the conflicts uses the same). */
  kinds?: KnownViewKinds;
};

/** Why a load did not restore drafts although some exist. */
export type DraftNotice = "blueprint-missing" | "no-edit-access";

export type AdoptResult = {
  definition: BlueprintDefinition;
  restore?: RestoreInfo;
  notice?: DraftNotice;
};

/** `${baseUrl}|${project}|${user}`: drafts never cross projects, environments or users. */
export function buildDraftScope(
  client: { project?: string; getBaseUrl?: () => string } | undefined,
  user: { uid?: string; email?: string } | undefined
): string | undefined {
  const who = user?.uid || user?.email;
  if (!client || !who) return undefined;
  let baseUrl = "";
  try {
    baseUrl = client.getBaseUrl?.() ?? "";
  } catch {
    baseUrl = "";
  }
  return `${baseUrl}|${client.project ?? ""}|${who}`;
}

/**
 * Restores in this page that are not finalized yet. A refetch while one is open merges the same
 * adopted drafts onto the newer server state (they are claimed by this page, so a second adopt
 * would not find them).
 */
const openRestores = new Map<string, PendingSaveDraft[]>();
const restoreKey = (scope: string, blueprintExternalId: string): string =>
  `${scope}|${blueprintExternalId}`;

export function hasOpenRestore(scope: string, blueprintExternalId: string): boolean {
  return openRestores.has(restoreKey(scope, blueprintExternalId));
}

export const draftKeyOf = (d: PendingSaveDraft): string =>
  draftKey(d.scope, d.blueprintExternalId, d.sessionId);

/** Deletes the adopted drafts and closes the restore. Safe to call twice. */
export async function releaseRestore(
  store: DraftStore,
  scope: string,
  blueprintExternalId: string,
  drafts: PendingSaveDraft[]
): Promise<void> {
  openRestores.delete(restoreKey(scope, blueprintExternalId));
  await Promise.all(drafts.map((d) => store.remove(draftKeyOf(d))));
}

/**
 * Called right after a load: adopts the drafts of page loads that are gone and merges them onto
 * the loaded definition. Returns the loaded definition untouched when there is nothing to restore.
 */
export async function applyPendingDrafts(args: {
  store: DraftStore;
  scope: string;
  loaded: { definition: BlueprintDefinition; reference: BlueprintReference };
  /** The user may edit this blueprint (app role and blueprint access). */
  canRestore: boolean;
  /**
   * Kind of every view the given rule groups bind to. With it, drafts compare with the scope a load
   * gives (`normalizeAsLoaded`); without it (or when it fails) only the order is normalised.
   */
  kindsFor?: (ruleGroups: RuleGroup[]) => Promise<KnownViewKinds>;
}): Promise<AdoptResult> {
  const { store, scope, loaded, canRestore, kindsFor } = args;
  const blueprintId = loaded.definition.externalId;
  const plain: AdoptResult = { definition: loaded.definition };
  if (!store.enabled || !blueprintId) return plain;

  const endSpan = perfSpan("load:draft-merge");
  try {
    const key = restoreKey(scope, blueprintId);
    const serverIsMissing = isMissingBlueprint(loaded.definition);

    let drafts = openRestores.get(key);
    if (!drafts) {
      if (!canRestore) {
        const foreign = (await store.listForBlueprint(scope, blueprintId)).filter(
          (d) => d.sessionId !== SESSION_ID
        );
        return foreign.length > 0 ? { ...plain, notice: "no-edit-access" } : plain;
      }
      drafts = await adoptOrphanedDrafts(store, scope, blueprintId);
    }
    if (drafts.length === 0) return plain;

    let kinds: KnownViewKinds = null;
    if (kindsFor) {
      try {
        kinds = await kindsFor([
          ...(loaded.definition.ruleGroups ?? []),
          ...drafts.flatMap((d) => d.definition?.ruleGroups ?? []),
        ]);
      } catch (error) {
        log.warn(
          "Couldn't read the rule views; comparing unsaved changes without the scope",
          error
        );
      }
    }
    const result = mergeDraftsOntoServer(loaded.definition, drafts, { serverIsMissing, kinds });
    if (result.discarded === "server-missing") {
      log.warn("Not restoring unsaved changes: the blueprint no longer exists", { blueprintId });
      await releaseRestore(store, scope, blueprintId, drafts);
      return { ...plain, notice: "blueprint-missing" };
    }
    if (result.nothingToRestore) {
      // Everything in the draft already reached DMS (or nothing was changed).
      await releaseRestore(store, scope, blueprintId, drafts);
      return plain;
    }
    openRestores.set(key, drafts);
    log.info("Restoring unsaved changes from an earlier session", {
      blueprintId,
      restoredCount: result.restoredCount,
      conflicts: result.conflicts.length,
    });
    return {
      definition: result.merged,
      restore: {
        server: loaded.definition,
        drafts,
        conflicts: result.conflicts,
        restoredCount: result.restoredCount,
        kinds,
      },
    };
  } catch (error) {
    // A broken draft must never stop a blueprint from opening.
    log.error("Could not restore unsaved changes; opening the saved version", error);
    return { definition: loaded.definition };
  } finally {
    endSpan();
  }
}

/** The merge with the user's keep/lose choices for the conflicts applied. */
export function resolveRestore(
  restore: RestoreInfo,
  keepKeys: ReadonlySet<string>
): BlueprintDefinition {
  return applyConflictChoices(restore.server, restore.drafts, restore.conflicts, keepKeys, {
    serverIsMissing: false,
    kinds: restore.kinds,
  }).merged;
}
