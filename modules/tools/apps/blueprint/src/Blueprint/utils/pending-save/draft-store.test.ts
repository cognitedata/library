import type { BlueprintDefinition } from "@/Blueprint/typings";
import {
  DRAFT_MAX_AGE_MS,
  DraftStore,
  type PendingSaveDraft,
  createMemoryBackend,
  draftKey,
} from "@/Blueprint/utils/pending-save/draft-store";
import { describe, expect, it } from "vitest";

type Backend = ReturnType<typeof createMemoryBackend>;

/** A backend that reports itself as IndexedDB and can be made to fail. */
function flakyBackend(failing: { on: boolean }): Backend {
  const inner = createMemoryBackend();
  const guard =
    <A extends unknown[], R>(fn: (...a: A) => Promise<R>) =>
    async (...a: A): Promise<R> => {
      if (failing.on) throw new Error("idb down");
      return fn(...a);
    };
  return {
    kind: "idb",
    put: guard(inner.put),
    get: guard(inner.get),
    list: guard(inner.list),
    deleteIfSeqAtMost: guard(inner.deleteIfSeqAtMost),
    remove: guard(inner.remove),
    modify: guard(inner.modify),
  };
}

const draft = (over: Partial<PendingSaveDraft> = {}): PendingSaveDraft => ({
  version: 1,
  scope: "s",
  blueprintExternalId: "bp",
  sessionId: "sess",
  changeSeq: 1,
  writtenAt: Date.now(),
  heartbeatAt: Date.now(),
  definition: { externalId: "bp", name: "n" } as BlueprintDefinition,
  base: null,
  keepServerIds: [],
  ruleGraphTrusted: true,
  ...over,
});

const key = draftKey("s", "bp", "sess");
const newStore = (now?: () => number) => new DraftStore(createMemoryBackend(), { now });

describe("DraftStore", () => {
  it("round-trips a draft", async () => {
    const store = newStore();
    await store.write(draft({ changeSeq: 3 }));
    expect((await store.read(key))?.changeSeq).toBe(3);
  });

  it("ignores a write older than what is stored", async () => {
    const store = newStore();
    await store.write(
      draft({ changeSeq: 5, definition: { externalId: "bp", name: "new" } as never })
    );
    expect(
      await store.write(
        draft({ changeSeq: 4, definition: { externalId: "bp", name: "old" } as never })
      )
    ).toBe(false);
    expect((await store.read(key))?.definition.name).toBe("new");
  });

  it("serializes writes in the order they were issued", async () => {
    const store = newStore();
    const writes = [1, 2, 3, 4].map((n) => store.write(draft({ changeSeq: n })));
    await Promise.all(writes);
    expect((await store.read(key))?.changeSeq).toBe(4);
  });

  it("deletes only when no newer edits were written", async () => {
    const store = newStore();
    await store.write(draft({ changeSeq: 5 }));
    expect(await store.deleteIfSeqAtMost(key, 4)).toBe(false);
    expect(await store.read(key)).toBeDefined();
    expect(await store.deleteIfSeqAtMost(key, 5)).toBe(true);
    expect(await store.read(key)).toBeUndefined();
  });

  it("does not let a slow older write bring a deleted draft back", async () => {
    const store = newStore();
    await store.write(draft({ changeSeq: 5 }));
    await store.deleteIfSeqAtMost(key, 5);
    expect(await store.write(draft({ changeSeq: 4 }))).toBe(false);
    expect(await store.read(key)).toBeUndefined();
    // Newer edits after the delete are written again.
    expect(await store.write(draft({ changeSeq: 6 }))).toBe(true);
  });

  it("remove() drops writes up to the given seq that are still in flight", async () => {
    const store = newStore();
    await store.write(draft({ changeSeq: 2 }));
    await store.remove(key, 2);
    expect(await store.write(draft({ changeSeq: 2 }))).toBe(false);
    expect(await store.read(key)).toBeUndefined();
  });

  it("drops drafts older than 30 days when listing", async () => {
    let now = 1_000_000;
    const store = newStore(() => now);
    await store.write(draft({ writtenAt: now }));
    now += DRAFT_MAX_AGE_MS + 1;
    expect(await store.listForBlueprint("s", "bp")).toEqual([]);
    expect(await store.read(key)).toBeUndefined();
  });

  it("lists only the scope and blueprint asked for, oldest first", async () => {
    const store = newStore();
    const t = Date.now();
    await store.write(draft({ sessionId: "b", writtenAt: t - 10 }));
    await store.write(draft({ sessionId: "a", writtenAt: t - 20, changeSeq: 1 }));
    await store.write(draft({ blueprintExternalId: "other" }));
    await store.write(draft({ scope: "other" }));
    const list = await store.listForBlueprint("s", "bp");
    expect(list.map((d) => d.sessionId)).toEqual(["a", "b"]);
  });

  it("claims a draft and keeps its seq", async () => {
    const store = newStore();
    await store.write(draft({ changeSeq: 7 }));
    const claimed = await store.claim(key, "me");
    expect(claimed?.claimedBy).toBe("me");
    expect(await store.write(draft({ changeSeq: 6 }))).toBe(false);
  });

  it("removeAllForBlueprint clears every session's draft of that blueprint only", async () => {
    const store = newStore();
    await store.write(draft({ sessionId: "a" }));
    await store.write(draft({ sessionId: "b" }));
    await store.write(draft({ blueprintExternalId: "other" }));
    await store.removeAllForBlueprint("s", "bp");
    expect(await store.listForBlueprint("s", "bp")).toEqual([]);
    expect(await store.listForBlueprint("s", "other")).toHaveLength(1);
  });

  it("is not durable with the memory backend and does nothing when disabled", async () => {
    const memory = newStore();
    expect(await memory.init()).toBe(false);
    const disabled = new DraftStore(createMemoryBackend(), { enabled: false });
    expect(await disabled.write(draft())).toBe(false);
    expect(await disabled.listForBlueprint("s", "bp")).toEqual([]);
  });

  it("touch() stamps the heartbeat without changing the seq", async () => {
    let now = 1000;
    const store = newStore(() => now);
    await store.write(draft({ changeSeq: 7, heartbeatAt: 1, writtenAt: 1000 }));
    now = 2000;
    await store.touch(key);
    const read = await store.read(key);
    expect(read?.heartbeatAt).toBe(2000);
    expect(read?.changeSeq).toBe(7);
    await expect(store.touch(draftKey("s", "bp", "missing"))).resolves.toBeUndefined();
  });

  it("claim() stamps the session and returns undefined for a missing draft", async () => {
    const store = newStore();
    await store.write(draft());
    expect((await store.claim(key, "other"))?.claimedBy).toBe("other");
    expect(await store.claim(draftKey("s", "bp", "none"), "other")).toBeUndefined();
  });

  it("does nothing when disabled for touch, claim, remove and delete", async () => {
    const disabled = new DraftStore(createMemoryBackend(), { enabled: false });
    await expect(disabled.touch(key)).resolves.toBeUndefined();
    expect(await disabled.claim(key, "x")).toBeUndefined();
    expect(await disabled.read(key)).toBeUndefined();
    expect(await disabled.deleteIfSeqAtMost(key, 1)).toBe(false);
    await expect(disabled.remove(key)).resolves.toBeUndefined();
    await expect(disabled.removeAllForBlueprint("s", "bp")).resolves.toBeUndefined();
  });

  it("becomes durable after the probe write of an IndexedDB backend works", async () => {
    const store = new DraftStore(flakyBackend({ on: false }));
    expect(await store.init()).toBe(true);
    expect(store.isDurable()).toBe(true);
  });

  it("is not durable when the probe fails, and every call degrades to a no-op", async () => {
    const failing = { on: true };
    const store = new DraftStore(flakyBackend(failing));
    expect(await store.init()).toBe(false);
    expect(store.isDurable()).toBe(false);
    expect(await store.write(draft())).toBe(false);
    expect(await store.read(key)).toBeUndefined();
    expect(await store.listForBlueprint("s", "bp")).toEqual([]);
    expect(await store.deleteIfSeqAtMost(key, 1)).toBe(false);
    await expect(store.remove(key)).resolves.toBeUndefined();
    await expect(store.removeAllForBlueprint("s", "bp")).resolves.toBeUndefined();
    expect(await store.claim(key, "x")).toBeUndefined();
    await expect(store.touch(key)).resolves.toBeUndefined();
  });

  it("removes unreadable rows when listing", async () => {
    const backend = createMemoryBackend();
    await backend.put({ key: draftKey("s", "bp", "bad"), seq: 1, json: "not json" });
    const store = new DraftStore(backend);
    expect(await store.listForBlueprint("s", "bp")).toEqual([]);
    expect(await backend.get(draftKey("s", "bp", "bad"))).toBeUndefined();
  });
});
