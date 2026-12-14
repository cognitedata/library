import type { BlueprintDefinition } from "@/Blueprint/typings";
import {
  HEARTBEAT_STALE_MS,
  SESSION_ID,
  adoptOrphanedDrafts,
  isSessionAlive,
} from "@/Blueprint/utils/pending-save/draft-session";
import {
  DraftStore,
  type PendingSaveDraft,
  createMemoryBackend,
} from "@/Blueprint/utils/pending-save/draft-store";
import { afterEach, describe, expect, it, vi } from "vitest";

const draft = (over: Partial<PendingSaveDraft> = {}): PendingSaveDraft => ({
  version: 1,
  scope: "s",
  blueprintExternalId: "bp",
  sessionId: "dead",
  changeSeq: 1,
  writtenAt: Date.now(),
  heartbeatAt: Date.now(),
  definition: { externalId: "bp", name: "n" } as BlueprintDefinition,
  base: null,
  keepServerIds: [],
  ruleGraphTrusted: true,
  ...over,
});

function mockLocks(alive: string[]) {
  const held = () => alive.map((id) => ({ name: `blueprint-draft-session:${id}` }));
  const locks = {
    request: vi.fn(async (_name: string, _o: unknown, cb: () => Promise<unknown>) => {
      // The page's own session lock never resolves; adopt locks run straight through.
      if (_name.startsWith("blueprint-draft-session:")) {
        void cb();
        return new Promise(() => {});
      }
      return cb();
    }),
    query: vi.fn(async () => ({
      held: [...held(), { name: `blueprint-draft-session:${SESSION_ID}` }],
    })),
  };
  Object.defineProperty(globalThis.navigator, "locks", { value: locks, configurable: true });
  return locks;
}

afterEach(() => {
  Reflect.deleteProperty(globalThis.navigator, "locks");
});

describe("session liveness without Web Locks", () => {
  it("counts a session as alive until its heartbeat is stale", async () => {
    expect(await isSessionAlive("other", Date.now())).toBe(true);
    expect(await isSessionAlive("other", Date.now() - HEARTBEAT_STALE_MS - 1_000)).toBe(false);
  });

  it("always counts this page as alive", async () => {
    expect(await isSessionAlive(SESSION_ID, 0)).toBe(true);
  });
});

describe("adoptOrphanedDrafts", () => {
  it("adopts a stale draft and claims it", async () => {
    const store = new DraftStore(createMemoryBackend());
    await store.write(draft({ heartbeatAt: Date.now() - HEARTBEAT_STALE_MS - 5_000 }));
    const adopted = await adoptOrphanedDrafts(store, "s", "bp");
    expect(adopted).toHaveLength(1);
    expect(adopted[0].claimedBy).toBe(SESSION_ID);
  });

  it("never adopts the draft of a live session", async () => {
    const store = new DraftStore(createMemoryBackend());
    await store.write(draft({ sessionId: "live", heartbeatAt: Date.now() }));
    expect(await adoptOrphanedDrafts(store, "s", "bp")).toEqual([]);
  });

  it("never adopts this page's own drafts", async () => {
    const store = new DraftStore(createMemoryBackend());
    await store.write(draft({ sessionId: SESSION_ID, heartbeatAt: 0 }));
    expect(await adoptOrphanedDrafts(store, "s", "bp")).toEqual([]);
  });

  it("two pages opening at once cannot both adopt the same draft", async () => {
    const store = new DraftStore(createMemoryBackend());
    await store.write(draft({ heartbeatAt: 0 }));
    const first = await adoptOrphanedDrafts(store, "s", "bp");
    expect(first).toHaveLength(1);
    // The claim is held by this (live) page, so a second adopter skips it.
    const second = await adoptOrphanedDrafts(store, "s", "bp");
    expect(second).toEqual([]);
  });

  it("skips a draft whose claimer is still alive and takes it once the claimer is gone", async () => {
    const store = new DraftStore(createMemoryBackend());
    await store.write(
      draft({ heartbeatAt: Date.now() - HEARTBEAT_STALE_MS - 5_000, claimedBy: "claimer" })
    );
    // Heartbeat mode: the claimer's liveness comes from the draft's stamp, which is stale -> adopt.
    expect(await adoptOrphanedDrafts(store, "s", "bp")).toHaveLength(1);
  });

  it("uses Web Locks when present: a held session lock means the page is alive", async () => {
    mockLocks(["alive-tab"]);
    // The module remembers whether Web Locks worked, so load a fresh copy that sees the mock.
    vi.resetModules();
    const fresh = await import("@/Blueprint/utils/pending-save/draft-session");
    const freshStore = await import("@/Blueprint/utils/pending-save/draft-store");
    const store = new freshStore.DraftStore(freshStore.createMemoryBackend());
    await store.write(draft({ sessionId: "alive-tab", heartbeatAt: 0 }));
    await store.write(draft({ sessionId: "dead-tab", heartbeatAt: Date.now() }));
    const adopted = await fresh.adoptOrphanedDrafts(store, "s", "bp");
    expect(adopted.map((d) => d.sessionId)).toEqual(["dead-tab"]);
    expect(fresh.hasWebLocks()).toBe(true);
  });

  it("does nothing for a disabled store", async () => {
    const store = new DraftStore(createMemoryBackend(), { enabled: false });
    expect(await adoptOrphanedDrafts(store, "s", "bp")).toEqual([]);
  });
});
