import { type DraftCapture, usePendingSaveDraft } from "@/Blueprint/hooks/usePendingSaveDraft";
import type { BlueprintDefinition } from "@/Blueprint/typings";
import { applyPendingDrafts } from "@/Blueprint/utils/pending-save/draft-adopt";
import { SESSION_ID } from "@/Blueprint/utils/pending-save/draft-session";
import {
  DraftStore,
  createMemoryBackend,
  draftKey,
  draftsHoldUserEdit,
  setDraftStoreForTests,
} from "@/Blueprint/utils/pending-save/draft-store";
import type { OrnateShapeObject } from "@/ornate/ornate";
import { act, renderHook } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it } from "vitest";

const shape = (id: string): OrnateShapeObject =>
  ({ className: "Rect", attrs: { id, type: "RECT", x: 0, y: 0 }, children: [] }) as never;

const def = (shapes: OrnateShapeObject[]): BlueprintDefinition =>
  ({
    externalId: "bp1",
    name: "bp",
    nonPDFFiles: [],
    ornateShapes: shapes,
    timeSeriesTags: [],
    ruleGroups: [],
    ruleBundles: [],
    shapeRuleGroups: {},
  }) as never;

const capture = (shapes: OrnateShapeObject[]): DraftCapture => ({
  definition: def(shapes),
  keepServerIds: [],
  ruleGraphTrusted: true,
});

let scopeCounter = 0;
let scope = "";
let store: DraftStore;
let changeSeqRef: { current: number };
const canvasLoadSettledRef = { current: true };
const saved = def([shape("a")]);

const mount = (initial: DraftCapture | undefined = capture([shape("a"), shape("b")])) => {
  let current: DraftCapture | undefined = initial;
  const hook = renderHook(() =>
    usePendingSaveDraft({
      enabled: true,
      externalId: "bp1",
      scope,
      changeSeqRef,
      canvasLoadSettledRef,
      capture: () => current,
      triggers: { isDirty: false, canvasTick: 0, blueprint: undefined },
    })
  );
  return {
    ...hook,
    setCapture: (next: DraftCapture | undefined) => {
      current = next;
    },
  };
};

const stored = () => store.listForBlueprint(scope, "bp1");

beforeEach(() => {
  scopeCounter += 1;
  scope = `base|proj|hook-user-${scopeCounter}`;
  store = new DraftStore(createMemoryBackend());
  setDraftStoreForTests(store);
  changeSeqRef = { current: 0 };
});

afterEach(() => {
  setDraftStoreForTests(undefined);
});

describe("usePendingSaveDraft", () => {
  it("stores the payload of a save as soon as it starts", async () => {
    const { result } = mount();
    act(() => result.current.setServerBase(saved));
    changeSeqRef.current = 2;

    await act(async () => {
      result.current.onSaveStarted(capture([shape("a"), shape("b")]), 2);
      await store.init();
    });

    const drafts = await stored();
    expect(drafts).toHaveLength(1);
    expect(drafts[0].sessionId).toBe(SESSION_ID);
    expect(drafts[0].definition.ornateShapes).toHaveLength(2);
  });

  it("deletes the draft once DMS confirmed the save and nothing changed since", async () => {
    const { result } = mount();
    act(() => result.current.setServerBase(saved));
    changeSeqRef.current = 2;
    const next = def([shape("a"), shape("b")]);
    await act(async () => {
      result.current.onSaveStarted(capture([shape("a"), shape("b")]), 2);
      await store.init();
    });
    expect(await stored()).toHaveLength(1);

    await act(async () => {
      result.current.onSaveConfirmed(next, [], 2);
      await store.init();
    });

    expect(await stored()).toHaveLength(0);
  });

  it("keeps the draft when edits were made while the save was in flight", async () => {
    const { result } = mount();
    act(() => result.current.setServerBase(saved));
    changeSeqRef.current = 2;
    await act(async () => {
      result.current.onSaveStarted(capture([shape("a"), shape("b")]), 2);
      await store.init();
    });
    changeSeqRef.current = 3; // edit during the save

    await act(async () => {
      result.current.onSaveConfirmed(def([shape("a"), shape("b")]), [], 2);
      await store.init();
    });

    expect(await stored()).toHaveLength(1);
  });

  it("writes unconfirmed changes when the page unmounts", async () => {
    const { result, unmount } = mount();
    act(() => result.current.setServerBase(saved));
    changeSeqRef.current = 1;

    await act(async () => {
      unmount();
      await store.init();
    });

    const drafts = await stored();
    expect(drafts).toHaveLength(1);
    expect(drafts[0].definition.ornateShapes).toHaveLength(2);
  });

  it("writes nothing on unmount once the changes are confirmed saved", async () => {
    const { result, unmount } = mount();
    act(() => result.current.setServerBase(saved));
    changeSeqRef.current = 2;
    await act(async () => {
      result.current.onSaveStarted(capture([shape("a"), shape("b")]), 2);
      await store.init();
    });
    await act(async () => {
      result.current.onSaveConfirmed(def([shape("a"), shape("b")]), [], 2);
      await store.init();
    });

    await act(async () => {
      unmount();
      await store.init();
    });

    expect(await stored()).toHaveLength(0);
  });

  it("writes nothing before the server state is known", async () => {
    const { result } = mount();
    changeSeqRef.current = 1;

    await act(async () => {
      result.current.onSaveStarted(capture([shape("a"), shape("b")]), 1);
      await store.init();
    });

    expect(await stored()).toHaveLength(0);
  });

  it("discard removes the draft for good", async () => {
    const { result } = mount();
    act(() => result.current.setServerBase(saved));
    changeSeqRef.current = 2;
    await act(async () => {
      result.current.onSaveStarted(capture([shape("a"), shape("b")]), 2);
      await store.init();
    });

    await act(async () => {
      await result.current.discard();
    });

    expect(await stored()).toHaveLength(0);
  });

  it("removeAll clears drafts of every page load for the blueprint", async () => {
    await store.write({
      version: 1,
      scope,
      blueprintExternalId: "bp1",
      sessionId: "other-load",
      changeSeq: 1,
      writtenAt: Date.now(),
      heartbeatAt: Date.now(),
      definition: def([shape("x")]),
      base: null,
      keepServerIds: [],
      ruleGraphTrusted: true,
    });
    const { result } = mount();

    await act(async () => {
      await result.current.removeAll();
    });

    expect(await stored()).toHaveLength(0);
  });

  it("an interrupted save written by the hook is restored by the next load", async () => {
    const { result } = mount();
    act(() => result.current.setServerBase(saved));
    changeSeqRef.current = 2;
    await act(async () => {
      result.current.onSaveStarted(capture([shape("a"), shape("b")]), 2);
      await store.init();
    });
    // Make the draft look like it belongs to a page load that is gone.
    const key = draftKey(scope, "bp1", SESSION_ID);
    const draft = await store.read(key);
    expect(draft).toBeDefined();
    await store.remove(key);
    await store.write({
      ...(draft as NonNullable<typeof draft>),
      sessionId: "gone",
      heartbeatAt: 1,
      writtenAt: Date.now(),
    });

    const restored = await applyPendingDrafts({
      store,
      scope,
      loaded: { definition: saved, reference: { externalId: "bp1" } as never },
      canRestore: true,
    });

    expect(restored.definition.ornateShapes.map((s) => s.attrs.id)).toEqual(["a", "b"]);
  });

  it("finalizeRestore stores the restored changes under this page load, then releases the adopted drafts", async () => {
    await store.write({
      version: 1,
      scope,
      blueprintExternalId: "bp1",
      sessionId: "gone",
      changeSeq: 1,
      writtenAt: Date.now(),
      heartbeatAt: 1,
      definition: def([shape("a"), shape("b")]),
      base: null,
      keepServerIds: [],
      ruleGraphTrusted: true,
    });
    const restoredResult = await applyPendingDrafts({
      store,
      scope,
      loaded: { definition: saved, reference: { externalId: "bp1" } as never },
      canRestore: true,
    });
    expect(restoredResult.restore).toBeDefined();
    const { result } = mount();
    changeSeqRef.current = 1;

    await act(async () => {
      await result.current.finalizeRestore(
        restoredResult.restore as NonNullable<typeof restoredResult.restore>,
        restoredResult.definition
      );
    });

    const drafts = await stored();
    expect(drafts.map((d) => d.sessionId)).toEqual([SESSION_ID]);
    expect(drafts[0].definition.ornateShapes).toHaveLength(2);
  });

  it("says whether the draft holds a user's change, until a confirmed save covers it", async () => {
    const { result } = mount();
    act(() => result.current.setServerBase(saved));
    changeSeqRef.current = 1;
    // A housekeeping save (the app tidying stored data on open): no user edit.
    await act(async () => {
      result.current.onSaveStarted(capture([shape("a")]), 1);
      await store.init();
    });
    expect((await stored())[0].userEdit).toBe(false);

    act(() => result.current.noteUserEdit());
    changeSeqRef.current = 2;
    await act(async () => {
      result.current.onSaveStarted(capture([shape("a"), shape("b")]), 2);
      await store.init();
    });
    expect((await stored())[0].userEdit).toBe(true);

    await act(async () => {
      result.current.onSaveConfirmed(def([shape("a"), shape("b")]), [], 2);
      await store.init();
    });
    changeSeqRef.current = 3;
    await act(async () => {
      result.current.onSaveStarted(capture([shape("a"), shape("b")]), 3);
      await store.init();
    });
    expect((await stored())[0].userEdit).toBe(false);
  });

  it("keeps the user-edit mark when edits were made while the save was in flight", async () => {
    const { result } = mount();
    act(() => result.current.setServerBase(saved));
    act(() => result.current.noteUserEdit());
    changeSeqRef.current = 2;
    await act(async () => {
      result.current.onSaveStarted(capture([shape("a"), shape("b")]), 2);
      await store.init();
    });
    changeSeqRef.current = 3; // edit during the save
    await act(async () => {
      result.current.onSaveConfirmed(def([shape("a"), shape("b")]), [], 2);
      result.current.onSaveStarted(capture([shape("a"), shape("b"), shape("c")]), 3);
      await store.init();
    });
    expect((await stored())[0].userEdit).toBe(true);
  });
});

describe("draftsHoldUserEdit", () => {
  const draftWith = (userEdit: boolean | undefined) => ({ userEdit }) as never;

  it("is false only when every draft says it holds no user change", () => {
    expect(draftsHoldUserEdit([draftWith(false)])).toBe(false);
    expect(draftsHoldUserEdit([draftWith(false), draftWith(true)])).toBe(true);
    expect(draftsHoldUserEdit([])).toBe(false);
  });

  it("counts a draft from an older build (no mark) as a user edit, as before", () => {
    expect(draftsHoldUserEdit([draftWith(undefined)])).toBe(true);
  });
});
