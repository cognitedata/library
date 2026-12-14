import type { BlueprintDefinition } from "@/Blueprint/typings";
import type { DraftBase } from "@/Blueprint/utils/pending-save/draft-base";
import { createLogger } from "@/utils/logger";

const log = createLogger("DraftStore");

/** Drafts older than this are dropped when read. */
export const DRAFT_MAX_AGE_MS = 30 * 24 * 60 * 60 * 1000;

/**
 * The changes of one page load that DMS has not confirmed yet, kept locally so they survive a
 * refresh. Written by the page, adopted (merged onto fresh DMS state) by the next page load.
 */
export type PendingSaveDraft = {
  version: 1;
  /** `${baseUrl}|${project}|${user}`: drafts never cross projects or users. */
  scope: string;
  blueprintExternalId: string;
  /** The page load that wrote it. */
  sessionId: string;
  /** The page load that adopted it (it then lives until that page finishes restoring). */
  claimedBy?: string;
  changeSeq: number;
  writtenAt: number;
  /** Liveness stamp for browsers without Web Locks. */
  heartbeatAt: number;
  /** Same build as the save payload: pending rule graph merged in, sanitized. */
  definition: BlueprintDefinition;
  /** Hashes of what DMS held when the changes were made; null = blueprint was never saved. */
  base: DraftBase | null;
  /** Ids the draft could not capture (export failures, unreadable shapes): DMS keeps its version. */
  keepServerIds: string[];
  /** False while the rule load was incomplete: the rule fields are not trusted. */
  ruleGraphTrusted: boolean;
  /**
   * Whether the changes include one the user made. False for a draft that only holds what the
   * app tidies on its own (a housekeeping save cut off by leaving the page): restoring it must
   * not count as an edit, or "Last edited" moves when someone merely opens the blueprint.
   * Missing on drafts from older builds, which count as user edits, as they always did.
   */
  userEdit?: boolean;
};

/** Does restoring these drafts restore something the user changed? */
export function draftsHoldUserEdit(drafts: readonly PendingSaveDraft[]): boolean {
  return drafts.some((draft) => draft.userEdit !== false);
}

export const draftKey = (scope: string, blueprintExternalId: string, sessionId: string): string =>
  `${scope}|${blueprintExternalId}|${sessionId}`;

export const draftPrefix = (scope: string, blueprintExternalId: string): string =>
  `${scope}|${blueprintExternalId}|`;

type Row = { key: string; seq: number; json: string };

/** Storage primitives. Every method is atomic with respect to the same key. */
export interface DraftBackend {
  readonly kind: "idb" | "memory";
  /** Stores the row unless a newer one (higher seq) is already there. Returns whether it stored. */
  put(row: Row): Promise<boolean>;
  get(key: string): Promise<Row | undefined>;
  list(prefix: string): Promise<Row[]>;
  /** Deletes the row only if its seq is at most `seq`. Returns whether it deleted. */
  deleteIfSeqAtMost(key: string, seq: number): Promise<boolean>;
  remove(key: string): Promise<void>;
  /** Read-modify-write in one transaction. `fn` returns the new row, or undefined to leave it. */
  modify(key: string, fn: (row: Row) => Row | undefined): Promise<Row | undefined>;
}

export function createMemoryBackend(): DraftBackend {
  const rows = new Map<string, Row>();
  return {
    kind: "memory",
    async put(row) {
      const stored = rows.get(row.key);
      if (stored && stored.seq > row.seq) return false;
      rows.set(row.key, row);
      return true;
    },
    async get(key) {
      return rows.get(key);
    },
    async list(prefix) {
      return [...rows.values()].filter((r) => r.key.startsWith(prefix));
    },
    async deleteIfSeqAtMost(key, seq) {
      const stored = rows.get(key);
      if (!stored || stored.seq > seq) return false;
      rows.delete(key);
      return true;
    },
    async remove(key) {
      rows.delete(key);
    },
    async modify(key, fn) {
      const stored = rows.get(key);
      if (!stored) return undefined;
      const next = fn(stored);
      if (!next) return stored;
      rows.set(key, next);
      return next;
    },
  };
}

const DB_NAME = "blueprint-pending-saves";
const STORE_NAME = "drafts";

function request<T>(req: IDBRequest<T>): Promise<T> {
  return new Promise((resolve, reject) => {
    req.onsuccess = () => resolve(req.result);
    req.onerror = () => reject(req.error);
  });
}

function transactionDone(tx: IDBTransaction): Promise<void> {
  return new Promise((resolve, reject) => {
    tx.oncomplete = () => resolve();
    tx.onerror = () => reject(tx.error);
    tx.onabort = () => reject(tx.error ?? new Error("IndexedDB transaction aborted"));
  });
}

export function createIndexedDbBackend(factory: IDBFactory = indexedDB): DraftBackend {
  let dbPromise: Promise<IDBDatabase> | undefined;
  const open = (): Promise<IDBDatabase> => {
    dbPromise ??= new Promise<IDBDatabase>((resolve, reject) => {
      const req = factory.open(DB_NAME, 1);
      req.onupgradeneeded = () => {
        if (!req.result.objectStoreNames.contains(STORE_NAME)) {
          req.result.createObjectStore(STORE_NAME, { keyPath: "key" });
        }
      };
      req.onsuccess = () => {
        const db = req.result;
        // Another tab upgrading the schema, or the browser evicting the DB: reopen next time.
        db.onversionchange = () => {
          db.close();
          dbPromise = undefined;
        };
        db.onclose = () => {
          dbPromise = undefined;
        };
        resolve(db);
      };
      req.onerror = () => {
        dbPromise = undefined;
        reject(req.error);
      };
      req.onblocked = () => {
        dbPromise = undefined;
        reject(new Error("IndexedDB open blocked"));
      };
    });
    return dbPromise;
  };

  return {
    kind: "idb",
    async put(row) {
      const db = await open();
      const tx = db.transaction(STORE_NAME, "readwrite");
      const store = tx.objectStore(STORE_NAME);
      const stored = (await request(store.get(row.key))) as Row | undefined;
      let wrote = false;
      if (!stored || stored.seq <= row.seq) {
        store.put(row);
        wrote = true;
      }
      await transactionDone(tx);
      return wrote;
    },
    async get(key) {
      const db = await open();
      const tx = db.transaction(STORE_NAME, "readonly");
      return (await request(tx.objectStore(STORE_NAME).get(key))) as Row | undefined;
    },
    async list(prefix) {
      const db = await open();
      const tx = db.transaction(STORE_NAME, "readonly");
      const range = IDBKeyRange.bound(prefix, `${prefix}\uffff`);
      return (await request(tx.objectStore(STORE_NAME).getAll(range))) as Row[];
    },
    async deleteIfSeqAtMost(key, seq) {
      const db = await open();
      const tx = db.transaction(STORE_NAME, "readwrite");
      const store = tx.objectStore(STORE_NAME);
      const stored = (await request(store.get(key))) as Row | undefined;
      let deleted = false;
      if (stored && stored.seq <= seq) {
        store.delete(key);
        deleted = true;
      }
      await transactionDone(tx);
      return deleted;
    },
    async remove(key) {
      const db = await open();
      const tx = db.transaction(STORE_NAME, "readwrite");
      tx.objectStore(STORE_NAME).delete(key);
      await transactionDone(tx);
    },
    async modify(key, fn) {
      const db = await open();
      const tx = db.transaction(STORE_NAME, "readwrite");
      const store = tx.objectStore(STORE_NAME);
      const stored = (await request(store.get(key))) as Row | undefined;
      let result = stored;
      if (stored) {
        const next = fn(stored);
        if (next) {
          store.put(next);
          result = next;
        }
      }
      await transactionDone(tx);
      return result;
    },
  };
}

function parseDraft(row: Row, now: number): PendingSaveDraft | undefined {
  try {
    const draft = JSON.parse(row.json) as PendingSaveDraft;
    if (!draft || draft.version !== 1 || !draft.definition) return undefined;
    if (now - (draft.writtenAt ?? 0) > DRAFT_MAX_AGE_MS) return undefined;
    return draft;
  } catch {
    return undefined;
  }
}

export type DraftStoreOptions = {
  /** When false the store keeps nothing across reloads, so callers skip all draft work. */
  enabled?: boolean;
  now?: () => number;
};

export class DraftStore {
  /** Chains operations per key so they run in the order they were issued. */
  private chains = new Map<string, Promise<unknown>>();
  /** Highest seq deleted per key by this page: older writes still in flight must not bring it back. */
  private tombstones = new Map<string, number>();
  private durable = false;
  private ready: Promise<boolean> | undefined;
  private warned = false;
  readonly enabled: boolean;
  private readonly now: () => number;

  constructor(
    private readonly backend: DraftBackend,
    options: DraftStoreOptions = {}
  ) {
    this.enabled = options.enabled ?? true;
    this.now = options.now ?? Date.now;
  }

  /** True once the backend survives a reload and a test write succeeded. */
  isDurable(): boolean {
    return this.enabled && this.durable;
  }

  /** Verifies the backend works. Resolves to `isDurable()`. Never rejects. */
  init(): Promise<boolean> {
    this.ready ??= (async () => {
      if (!this.enabled || this.backend.kind !== "idb") return false;
      try {
        const key = `__probe__|${this.now()}`;
        await this.backend.put({ key, seq: 0, json: "{}" });
        await this.backend.remove(key);
        this.durable = true;
      } catch (error) {
        this.markBroken(error);
      }
      return this.durable;
    })();
    return this.ready;
  }

  private markBroken(error: unknown): void {
    this.durable = false;
    if (!this.warned) {
      this.warned = true;
      log.warn("Local drafts unavailable; unsaved changes will not survive a refresh", error);
    }
  }

  private enqueue<T>(key: string, op: () => Promise<T>): Promise<T> {
    const tail = this.chains.get(key) ?? Promise.resolve();
    const next = tail.then(op, op);
    const settled = next.catch(() => undefined);
    this.chains.set(key, settled);
    void settled.then(() => {
      if (this.chains.get(key) === settled) this.chains.delete(key);
    });
    return next;
  }

  /** Writes the draft. A write older than what is stored, or than a delete, is ignored. */
  write(draft: PendingSaveDraft): Promise<boolean> {
    if (!this.enabled) return Promise.resolve(false);
    const key = draftKey(draft.scope, draft.blueprintExternalId, draft.sessionId);
    return this.enqueue(key, async () => {
      const tomb = this.tombstones.get(key);
      if (tomb !== undefined && draft.changeSeq <= tomb) return false;
      try {
        await this.init();
        const stored = await this.backend.put({
          key,
          seq: draft.changeSeq,
          json: JSON.stringify(draft),
        });
        return stored;
      } catch (error) {
        this.markBroken(error);
        return false;
      }
    });
  }

  async read(key: string): Promise<PendingSaveDraft | undefined> {
    if (!this.enabled) return undefined;
    try {
      const row = await this.backend.get(key);
      return row ? parseDraft(row, this.now()) : undefined;
    } catch (error) {
      this.markBroken(error);
      return undefined;
    }
  }

  /** All drafts of one blueprint and scope, oldest first. Expired or unreadable ones are removed. */
  async listForBlueprint(scope: string, blueprintExternalId: string): Promise<PendingSaveDraft[]> {
    if (!this.enabled) return [];
    try {
      const rows = await this.backend.list(draftPrefix(scope, blueprintExternalId));
      const now = this.now();
      const drafts: PendingSaveDraft[] = [];
      for (const row of rows) {
        const draft = parseDraft(row, now);
        if (draft) drafts.push(draft);
        else await this.backend.remove(row.key);
      }
      return drafts.sort((a, b) => a.writtenAt - b.writtenAt);
    } catch (error) {
      this.markBroken(error);
      return [];
    }
  }

  /** Deletes the draft unless it already holds edits newer than `seq`. */
  deleteIfSeqAtMost(key: string, seq: number): Promise<boolean> {
    if (!this.enabled) return Promise.resolve(false);
    return this.enqueue(key, async () => {
      this.tombstones.set(key, Math.max(this.tombstones.get(key) ?? -1, seq));
      try {
        return await this.backend.deleteIfSeqAtMost(key, seq);
      } catch (error) {
        this.markBroken(error);
        return false;
      }
    }).then((deleted) => {
      // Edits newer than `seq` keep the draft, so they must not be blocked by the tombstone.
      if (!deleted) this.tombstones.delete(key);
      return deleted;
    });
  }

  /** Removes the draft whatever it holds. Writes up to `upToSeq` still in flight are dropped. */
  remove(key: string, upToSeq = Number.MAX_SAFE_INTEGER): Promise<void> {
    if (!this.enabled) return Promise.resolve();
    return this.enqueue(key, async () => {
      this.tombstones.set(key, upToSeq);
      try {
        await this.backend.remove(key);
      } catch (error) {
        this.markBroken(error);
      }
    });
  }

  async removeAllForBlueprint(scope: string, blueprintExternalId: string): Promise<void> {
    if (!this.enabled) return;
    try {
      const rows = await this.backend.list(draftPrefix(scope, blueprintExternalId));
      await Promise.all(rows.map((row) => this.remove(row.key)));
    } catch (error) {
      this.markBroken(error);
    }
  }

  /** Marks a draft as adopted by `sessionId`. Returns the updated draft (undefined if it is gone). */
  async claim(key: string, sessionId: string): Promise<PendingSaveDraft | undefined> {
    if (!this.enabled) return undefined;
    try {
      const row = await this.backend.modify(key, (stored) => {
        const draft = parseDraft(stored, this.now());
        if (!draft) return undefined;
        return { ...stored, json: JSON.stringify({ ...draft, claimedBy: sessionId }) };
      });
      return row ? parseDraft(row, this.now()) : undefined;
    } catch (error) {
      this.markBroken(error);
      return undefined;
    }
  }

  /** Heartbeat stamp, for browsers without Web Locks. Does not change the draft's seq. */
  async touch(key: string): Promise<void> {
    if (!this.enabled) return;
    try {
      await this.backend.modify(key, (stored) => {
        const draft = parseDraft(stored, this.now());
        if (!draft) return undefined;
        return { ...stored, json: JSON.stringify({ ...draft, heartbeatAt: this.now() }) };
      });
    } catch (error) {
      this.markBroken(error);
    }
  }
}

let defaultStore: DraftStore | undefined;

/** The page-wide store: IndexedDB when the browser has it, otherwise a disabled no-op store. */
export function getDraftStore(): DraftStore {
  if (!defaultStore) {
    let backend: DraftBackend | undefined;
    try {
      if (typeof indexedDB !== "undefined" && indexedDB) backend = createIndexedDbBackend();
    } catch {
      backend = undefined;
    }
    defaultStore = backend
      ? new DraftStore(backend)
      : new DraftStore(createMemoryBackend(), { enabled: false });
  }
  return defaultStore;
}

/** Test hook: replace (or reset with undefined) the page-wide store. */
export function setDraftStoreForTests(store: DraftStore | undefined): void {
  defaultStore = store;
}
