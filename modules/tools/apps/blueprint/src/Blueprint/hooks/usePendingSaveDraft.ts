import type { BlueprintDefinition } from "@/Blueprint/typings";
import { type RestoreInfo, releaseRestore } from "@/Blueprint/utils/pending-save/draft-adopt";
import { type DraftBase, buildDraftBase } from "@/Blueprint/utils/pending-save/draft-base";
import {
  SESSION_ID,
  ensureSessionLock,
  hasWebLocks,
  startHeartbeat,
} from "@/Blueprint/utils/pending-save/draft-session";
import {
  type PendingSaveDraft,
  draftKey,
  draftsHoldUserEdit,
  getDraftStore,
} from "@/Blueprint/utils/pending-save/draft-store";
import { createLogger } from "@/utils/logger";
import { type MutableRefObject, useCallback, useEffect, useMemo, useRef, useState } from "react";

const log = createLogger("usePendingSaveDraft");

/**
 * The page's change counter restarts at 0 on every mount, but the store rejects writes older than
 * what it holds (and than a delete). Each mount therefore stores `offset + changeSeq`, with offsets
 * that only ever grow within a page load.
 */
const SEQ_SPACING = 1_000_000;
let lastSeqOffset = 0;
function nextSeqOffset(): number {
  lastSeqOffset = Math.max(Date.now() * 1_000, lastSeqOffset + SEQ_SPACING);
  return lastSeqOffset;
}

/** Quiet time after the last change before the draft is written. */
const WRITE_DELAY_MS = 1_000;
/** A draft is written at least this often while the user keeps editing. */
const WRITE_MAX_WAIT_MS = 5_000;

/** What the page captured from the canvas for a draft (same build as the save payload). */
export type DraftCapture = {
  definition: BlueprintDefinition;
  /** Ids the capture could not include (export failures, unreadable shapes, rejected shapes). */
  keepServerIds: string[];
  /** False while the rule load was incomplete. */
  ruleGraphTrusted: boolean;
};

type Args = {
  /** The user may edit this blueprint. */
  enabled: boolean;
  externalId: string;
  scope: string | undefined;
  changeSeqRef: MutableRefObject<number>;
  /** True once the blueprint has fully loaded on the canvas. */
  canvasLoadSettledRef: MutableRefObject<boolean>;
  /** Exports the canvas like a save would. Undefined while the export is not complete. */
  capture: () => DraftCapture | undefined;
  /** Re-run triggers for the debounced write (same as autosave). */
  triggers: { isDirty: boolean; canvasTick: number; blueprint: unknown };
};

type Tracked = {
  id: string;
  /** Hashes of what DMS holds. undefined = not known yet, null = blueprint never saved. */
  base: DraftBase | null | undefined;
  /** Highest change seq that is safe locally (written, or confirmed saved). */
  draftSeq: number;
  /** The user made a change DMS has not confirmed yet (see `PendingSaveDraft.userEdit`). */
  userEdit: boolean;
};

/**
 * Keeps a local copy of the changes DMS has not confirmed yet, so a refresh, crash or closed tab
 * does not lose them (see src/Blueprint/utils/pending-save/). Everything is a no-op when the
 * browser has no usable IndexedDB.
 */
export function usePendingSaveDraft({
  enabled,
  externalId,
  scope,
  changeSeqRef,
  canvasLoadSettledRef,
  capture,
  triggers,
}: Args) {
  const store = useMemo(() => getDraftStore(), []);
  const seqOffset = useRef<number>(0);
  if (seqOffset.current === 0) seqOffset.current = nextSeqOffset();
  const active = enabled && store.enabled && Boolean(scope) && Boolean(externalId);
  const tracked = useRef<Tracked>({
    id: externalId,
    base: undefined,
    draftSeq: 0,
    userEdit: false,
  });
  const captureRef = useRef(capture);
  captureRef.current = capture;
  const scopeRef = useRef(scope);
  scopeRef.current = scope;
  const activeRef = useRef(active);
  activeRef.current = active;

  /** The tracking state of the blueprint currently open (reset when another one opens). */
  const track = useCallback((): Tracked => {
    if (tracked.current.id !== externalId) {
      tracked.current = { id: externalId, base: undefined, draftSeq: 0, userEdit: false };
    }
    return tracked.current;
  }, [externalId]);

  const keyOf = useCallback(
    (): string | undefined =>
      scopeRef.current ? draftKey(scopeRef.current, externalId, SESSION_ID) : undefined,
    [externalId]
  );

  // Start holding the session lock and verify the store early, so the unload decision is informed.
  useEffect(() => {
    if (!active) return;
    void ensureSessionLock();
    void store.init();
    const key = keyOf();
    return key ? startHeartbeat(store, key) : undefined;
  }, [active, store, keyOf]);

  const write = useCallback(
    async (built: DraftCapture, seq: number): Promise<boolean> => {
      const t = track();
      const scopeNow = scopeRef.current;
      if (!activeRef.current || !scopeNow || t.base === undefined) return false;
      const draft: PendingSaveDraft = {
        version: 1,
        scope: scopeNow,
        blueprintExternalId: externalId,
        sessionId: SESSION_ID,
        changeSeq: seqOffset.current + seq,
        writtenAt: Date.now(),
        heartbeatAt: Date.now(),
        definition: built.definition,
        base: t.base,
        keepServerIds: built.keepServerIds,
        ruleGraphTrusted: built.ruleGraphTrusted,
        userEdit: t.userEdit,
      };
      const ok = await store.write(draft);
      if (ok && tracked.current.id === externalId) {
        tracked.current.draftSeq = Math.max(tracked.current.draftSeq, seq);
      }
      return ok;
    },
    [externalId, store, track]
  );

  const writeFromCanvas = useCallback((): Promise<boolean> => {
    if (!activeRef.current || !canvasLoadSettledRef.current) return Promise.resolve(false);
    const t = track();
    const seq = changeSeqRef.current;
    if (t.base === undefined || seq <= t.draftSeq) return Promise.resolve(false);
    let built: DraftCapture | undefined;
    try {
      built = captureRef.current();
    } catch (error) {
      log.warn("Could not capture the canvas for a local draft", error);
      return Promise.resolve(false);
    }
    return built ? write(built, seq) : Promise.resolve(false);
  }, [canvasLoadSettledRef, changeSeqRef, track, write]);

  // Debounced write after changes (with a maximum wait while the user keeps editing).
  const [rearm, setRearm] = useState(0);
  const pendingSince = useRef<number | undefined>(undefined);
  const { isDirty, canvasTick, blueprint } = triggers;
  // The triggers re-arm the timer on purpose.
  useEffect(() => {
    if (!active) return;
    if (changeSeqRef.current <= track().draftSeq) {
      pendingSince.current = undefined;
      return;
    }
    const now = Date.now();
    pendingSince.current ??= now;
    const wait = Math.max(
      0,
      Math.min(WRITE_DELAY_MS, pendingSince.current + WRITE_MAX_WAIT_MS - now)
    );
    let idleHandle: number | undefined;
    const run = () => {
      pendingSince.current = undefined;
      const seqAtRun = changeSeqRef.current;
      void writeFromCanvas().then(() => {
        // Edits arrived while writing: go again.
        if (changeSeqRef.current > Math.max(seqAtRun, tracked.current.draftSeq)) {
          setRearm((n) => n + 1);
        }
      });
    };
    const timer = window.setTimeout(() => {
      const ric = (
        window as { requestIdleCallback?: (cb: () => void, o?: { timeout: number }) => number }
      ).requestIdleCallback;
      if (ric) idleHandle = ric(run, { timeout: 1_500 });
      else run();
    }, wait);
    return () => {
      window.clearTimeout(timer);
      if (idleHandle !== undefined) {
        (window as { cancelIdleCallback?: (h: number) => void }).cancelIdleCallback?.(idleHandle);
      }
    };
  }, [
    active,
    isDirty,
    canvasTick,
    blueprint,
    rearm,
    externalId,
    changeSeqRef,
    track,
    writeFromCanvas,
  ]);

  // Best effort when the page is going away: start the write right now.
  useEffect(() => {
    if (!active) return;
    const flush = () => {
      void writeFromCanvas();
    };
    const onHide = () => {
      if (document.visibilityState === "hidden") flush();
    };
    window.addEventListener("pagehide", flush);
    document.addEventListener("visibilitychange", onHide);
    return () => {
      window.removeEventListener("pagehide", flush);
      document.removeEventListener("visibilitychange", onHide);
    };
  }, [active, writeFromCanvas]);

  // Leaving the page without a guard (browser back/forward to another blueprint) unmounts it.
  const writeFromCanvasRef = useRef(writeFromCanvas);
  writeFromCanvasRef.current = writeFromCanvas;
  useEffect(
    () => () => {
      void writeFromCanvasRef.current();
    },
    []
  );

  /** Records what DMS holds: the loaded server state (null = the blueprint was never saved). */
  const setServerBase = useCallback(
    (server: BlueprintDefinition | null) => {
      const t = track();
      t.base = server ? buildDraftBase(server) : null;
    },
    [track]
  );

  /** The user changed something (every `markUserEdit`); drafts from now on say so. */
  const noteUserEdit = useCallback(() => {
    track().userEdit = true;
  }, [track]);

  /** A save is about to start with this payload: make sure a refresh now cannot lose it. */
  const onSaveStarted = useCallback(
    (capture: DraftCapture, seq: number) => {
      if (!activeRef.current) return;
      void write(capture, seq);
    },
    [write]
  );

  /**
   * DMS confirmed `saved`: it becomes the new base, and the draft goes unless edits were made
   * since (those keep it). `leftOutIds` are shapes the save could not write.
   */
  const onSaveConfirmed = useCallback(
    (saved: BlueprintDefinition, leftOutIds: string[], seq: number) => {
      const t = track();
      t.base = buildDraftBase(saved, t.base ?? null, leftOutIds);
      const key = keyOf();
      if (!key || !activeRef.current) return;
      if (changeSeqRef.current <= seq) {
        t.draftSeq = Math.max(t.draftSeq, seq);
        t.userEdit = false;
        void store.deleteIfSeqAtMost(key, seqOffset.current + seq);
      }
    },
    [changeSeqRef, keyOf, store, track]
  );

  /** The user chose to leave without saving: the changes must not come back. */
  const discard = useCallback(async () => {
    const key = keyOf();
    if (!key || !activeRef.current) return;
    // Writes up to the current change are dropped; later edits (if the user stays) are kept.
    tracked.current.draftSeq = Math.max(tracked.current.draftSeq, changeSeqRef.current);
    await store.remove(key, seqOffset.current + changeSeqRef.current);
  }, [changeSeqRef, keyOf, store]);

  /** The blueprint was deleted: no draft of it may survive, whichever page load wrote it. */
  const removeAll = useCallback(async () => {
    if (!scopeRef.current || !store.enabled) return;
    await store.removeAllForBlueprint(scopeRef.current, externalId);
  }, [externalId, store]);

  /**
   * The restore is settled (conflicts resolved): this page takes over the changes. They are
   * written to this page's own draft first; only then are the adopted drafts released, so a crash
   * in between loses nothing (the adopted ones are simply adopted again).
   */
  const finalizeRestore = useCallback(
    async (restore: RestoreInfo, finalDefinition: BlueprintDefinition): Promise<boolean> => {
      const scopeNow = scopeRef.current;
      if (!scopeNow || !activeRef.current) return false;
      const t = track();
      t.base = buildDraftBase(restore.server);
      t.userEdit = t.userEdit || draftsHoldUserEdit(restore.drafts);
      // The page has marked the restored changes dirty already, so this seq covers them; the next
      // edit gets a higher one and is written normally.
      const seq = changeSeqRef.current;
      const ok = await write(
        {
          definition: finalDefinition,
          keepServerIds: [...new Set(restore.drafts.flatMap((d) => d.keepServerIds))],
          ruleGraphTrusted: restore.drafts.every((d) => d.ruleGraphTrusted),
        },
        seq
      );
      if (!ok) {
        log.warn("Could not store the restored changes locally; keeping the adopted drafts");
        return false;
      }
      await releaseRestore(store, scopeNow, externalId, restore.drafts);
      return true;
    },
    [changeSeqRef, externalId, store, track, write]
  );

  /**
   * True when a refresh right now would lose nothing: the latest change is in a durable local
   * draft and a reload can tell this page is gone (Web Locks). Otherwise the browser keeps asking.
   */
  const isStoredUpToDate = useCallback((): boolean => {
    if (!activeRef.current || !store.isDurable() || !hasWebLocks()) return false;
    return track().draftSeq >= changeSeqRef.current;
  }, [changeSeqRef, store, track]);

  return {
    setServerBase,
    noteUserEdit,
    onSaveStarted,
    onSaveConfirmed,
    discard,
    removeAll,
    finalizeRestore,
    isStoredUpToDate,
  };
}
