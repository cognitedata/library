import type { DraftStore, PendingSaveDraft } from "@/Blueprint/utils/pending-save/draft-store";
import { draftKey } from "@/Blueprint/utils/pending-save/draft-store";
import { v4 as uuid } from "uuid";

/** One id per page load. Its drafts are "orphaned" once this page is gone. */
export const SESSION_ID: string = uuid();

export const HEARTBEAT_INTERVAL_MS = 20_000;
/** Without Web Locks: a session that has not stamped its drafts for this long counts as gone. */
export const HEARTBEAT_STALE_MS = 60_000;

const sessionLockName = (sessionId: string): string => `blueprint-draft-session:${sessionId}`;
const adoptLockName = (scope: string, blueprintExternalId: string): string =>
  `blueprint-draft-adopt:${scope}|${blueprintExternalId}`;

type LockInfo = { name?: string };
type LockManagerLike = {
  request: (
    name: string,
    options: { mode?: string },
    callback: () => Promise<unknown>
  ) => Promise<unknown>;
  query: () => Promise<{ held?: LockInfo[] }>;
};

function lockManager(): LockManagerLike | undefined {
  try {
    const locks = (globalThis.navigator as { locks?: LockManagerLike } | undefined)?.locks;
    return locks && typeof locks.request === "function" && typeof locks.query === "function"
      ? locks
      : undefined;
  } catch {
    return undefined;
  }
}

let sessionLockReady: Promise<boolean> | undefined;
let sessionLockGranted = false;

/**
 * Holds this page load's session lock for as long as the page lives (the browser releases it on a
 * refresh, crash or closed tab). Resolves true once granted, false when Web Locks are unavailable
 * or blocked (opaque origins, some embedded frames).
 */
export function ensureSessionLock(): Promise<boolean> {
  sessionLockReady ??= new Promise<boolean>((resolve) => {
    const locks = lockManager();
    if (!locks) {
      resolve(false);
      return;
    }
    const timeout = setTimeout(() => resolve(sessionLockGranted), 1_000);
    try {
      locks
        .request(sessionLockName(SESSION_ID), { mode: "exclusive" }, () => {
          sessionLockGranted = true;
          clearTimeout(timeout);
          resolve(true);
          return new Promise<void>(() => {}); // held until the page goes away
        })
        .catch(() => {
          clearTimeout(timeout);
          resolve(false);
        });
    } catch {
      clearTimeout(timeout);
      resolve(false);
    }
  });
  return sessionLockReady;
}

/** True when this browser grants Web Locks to this page (known after `ensureSessionLock`). */
export function hasWebLocks(): boolean {
  return sessionLockGranted;
}

async function heldLockNames(): Promise<Set<string> | undefined> {
  const locks = lockManager();
  if (!locks) return undefined;
  try {
    const { held } = await locks.query();
    return new Set((held ?? []).map((l) => l.name ?? ""));
  } catch {
    return undefined;
  }
}

/** Whether the page load `sessionId` is still open. `heartbeatAt` is used without Web Locks. */
export async function isSessionAlive(sessionId: string, heartbeatAt: number): Promise<boolean> {
  if (sessionId === SESSION_ID) return true;
  if (await ensureSessionLock()) {
    const held = await heldLockNames();
    if (held) return held.has(sessionLockName(sessionId));
  }
  return Date.now() - heartbeatAt <= HEARTBEAT_STALE_MS;
}

const inPageMutex = new Map<string, Promise<unknown>>();

/** Runs `fn` exclusively across tabs (Web Locks) and across callers in this page. */
export async function withAdoptLock<T>(
  scope: string,
  blueprintExternalId: string,
  fn: () => Promise<T>
): Promise<T> {
  const name = adoptLockName(scope, blueprintExternalId);
  const tail = inPageMutex.get(name) ?? Promise.resolve();
  const run = async (): Promise<T> => {
    const locks = (await ensureSessionLock()) ? lockManager() : undefined;
    if (!locks) return fn();
    let result!: T;
    await locks.request(name, { mode: "exclusive" }, async () => {
      result = await fn();
    });
    return result;
  };
  const next = tail.then(run, run);
  const settled = next.catch(() => undefined);
  inPageMutex.set(name, settled);
  void settled.then(() => {
    if (inPageMutex.get(name) === settled) inPageMutex.delete(name);
  });
  return next;
}

/**
 * Takes over the drafts of page loads that are gone, oldest first. Drafts of live pages, and
 * drafts another live page already adopted, are left alone. Two pages opening at once cannot both
 * adopt the same draft: the claim happens inside the adopt lock.
 */
export async function adoptOrphanedDrafts(
  store: DraftStore,
  scope: string,
  blueprintExternalId: string
): Promise<PendingSaveDraft[]> {
  if (!store.enabled) return [];
  return withAdoptLock(scope, blueprintExternalId, async () => {
    const drafts = await store.listForBlueprint(scope, blueprintExternalId);
    const adopted: PendingSaveDraft[] = [];
    for (const draft of drafts) {
      if (draft.sessionId === SESSION_ID) continue;
      if (await isSessionAlive(draft.sessionId, draft.heartbeatAt)) continue;
      if (
        draft.claimedBy &&
        (draft.claimedBy === SESSION_ID ||
          (await isSessionAlive(draft.claimedBy, draft.heartbeatAt)))
      ) {
        continue;
      }
      const claimed = await store.claim(
        draftKey(draft.scope, draft.blueprintExternalId, draft.sessionId),
        SESSION_ID
      );
      if (claimed) adopted.push(claimed);
    }
    return adopted;
  });
}

const heartbeatKeys = new Set<string>();
let heartbeatTimer: ReturnType<typeof setInterval> | undefined;

/** Keeps `key` stamped as alive. Only matters without Web Locks; harmless with them. */
export function startHeartbeat(store: DraftStore, key: string): () => void {
  heartbeatKeys.add(key);
  if (heartbeatTimer === undefined && typeof setInterval === "function") {
    heartbeatTimer = setInterval(() => {
      for (const k of heartbeatKeys) void store.touch(k);
    }, HEARTBEAT_INTERVAL_MS);
  }
  return () => {
    heartbeatKeys.delete(key);
    if (heartbeatKeys.size === 0 && heartbeatTimer !== undefined) {
      clearInterval(heartbeatTimer);
      heartbeatTimer = undefined;
    }
  };
}
