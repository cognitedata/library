import type Konva from "konva";

import { shortcutDebugLog } from "@/utils/debug-shortcuts";
import { createLogger } from "@/utils/logger";
import { perfSpan } from "@/utils/perf";

import type { CogniteOrnate } from "../ornate";

import type { ApplyResult } from "./apply-diff";
import { applyDiff, indexLiveNodes } from "./apply-diff";
import type { NodeChange, Snapshot, SnapshotDiff } from "./snapshot-diff";
import {
  buildSnapshot,
  cleanAttrs,
  composeDiffs,
  diffHasStructuralChange,
  diffSnapshots,
  invertDiff,
  isEmptyDiff,
  layerParentKey,
} from "./snapshot-diff";

const log = createLogger("CanvasHistory");

export const HISTORY_MAX_STEPS = 100;
export const HISTORY_COALESCE_MS = 1000;
const REBASE_DEBOUNCE_MS = 250;
const REBASE_MAX_WAIT_MS = 1500;

export type HistoryDirection = "undo" | "redo";

export type HistoryAppliedInfo = {
  direction: HistoryDirection;
  label: string;
  diff: SnapshotDiff;
  result: ApplyResult;
};

/**
 * Hooks for state that lives outside the Konva tree but must travel with an undo step
 * (e.g. sticky "suppressed annotation" ids in Blueprint).
 */
export type HistoryAdapter = {
  /** Snapshot of external state; captured at every rebase/commit. */
  captureMeta?: () => unknown;
  /** Restore external state (called for both undo and redo with the target-side meta). */
  applyMeta?: (meta: unknown, info: Omit<HistoryAppliedInfo, "result">) => void;
  /** Called after the canvas has been mutated. */
  onApplied?: (info: HistoryAppliedInfo) => void;
  /**
   * Nodes a document creates for itself after it loads (diagram annotation rects). They are never
   * in a step's diff, so when undo/redo removes their document they are removed with it.
   */
  isHydratedChild?: (node: Konva.Node) => boolean;
};

export type HistoryState = {
  canUndo: boolean;
  canRedo: boolean;
  undoLabel: string | undefined;
  redoLabel: string | undefined;
  /** Length of the undo stack: drops when a step is undone. */
  undoDepth: number;
};

/** Side effects that travel with an undo step (they stay attached when the step moves between stacks). */
export type StepEffects = {
  /** Runs after the step was re-applied by redo, once `getState()` already includes it again. */
  onRedo?: () => void;
};

type Entry = {
  label: string;
  diff: SnapshotDiff;
  time: number;
  metaBefore: unknown;
  metaAfter: unknown;
  effects?: StepEffects;
};

const EMPTY_STATE: HistoryState = {
  canUndo: false,
  canRedo: false,
  undoLabel: undefined,
  redoLabel: undefined,
  undoDepth: 0,
};

/**
 * Diff-based undo/redo for the Ornate canvas.
 *
 * - Entries are recorded explicitly: user mutation sites call `ornate.emitSaveEvent({ history: "Move" })`
 *   (or `ornate.history.commit(label)`). System saves, load/reset and hydration only `rebase()`
 *   so they are never undoable.
 * - Each entry is a diff of `ornate.export()` output, applied as a three-way merge.
 * - Disabled while the canvas is read-only (viewers).
 */
export class CanvasHistory {
  private undoStack: Entry[] = [];
  private redoStack: Entry[] = [];
  private baseline: Snapshot | undefined;
  private baselineMeta: unknown;
  private adapter: HistoryAdapter = {};
  private listeners = new Set<() => void>();
  private state: HistoryState = EMPTY_STATE;
  private rebaseTimer: ReturnType<typeof setTimeout> | undefined;
  private rebaseFirstScheduledAt = 0;
  private applying = false;
  /** Open batches (nestable). While > 0, commits are held back and recorded once by `endBatch`. */
  private batchDepth = 0;
  private batchLabel: string | undefined;

  constructor(
    private readonly ornate: CogniteOrnate,
    private readonly options: { now?: () => number; maxSteps?: number; coalesceMs?: number } = {}
  ) {}

  private now(): number {
    return this.options.now ? this.options.now() : Date.now();
  }

  get enabled(): boolean {
    return !this.ornate.readOnly;
  }

  setAdapter(adapter: HistoryAdapter): void {
    this.adapter = adapter;
  }

  // -- state for the UI (stable object identity between changes: useSyncExternalStore) --

  getState = (): HistoryState => this.state;

  subscribe = (listener: () => void): (() => void) => {
    this.listeners.add(listener);
    return () => {
      this.listeners.delete(listener);
    };
  };

  get canUndo(): boolean {
    return this.enabled && this.undoStack.length > 0;
  }

  get canRedo(): boolean {
    return this.enabled && this.redoStack.length > 0;
  }

  get isApplying(): boolean {
    return this.applying;
  }

  private notify(): void {
    const next: HistoryState = {
      canUndo: this.canUndo,
      canRedo: this.canRedo,
      undoLabel: this.undoStack[this.undoStack.length - 1]?.label,
      redoLabel: this.redoStack[this.redoStack.length - 1]?.label,
      undoDepth: this.undoStack.length,
    };
    const s = this.state;
    if (
      s.canUndo === next.canUndo &&
      s.canRedo === next.canRedo &&
      s.undoLabel === next.undoLabel &&
      s.redoLabel === next.redoLabel &&
      s.undoDepth === next.undoDepth
    ) {
      return;
    }
    this.state = next;
    this.listeners.forEach((l) => l());
  }

  /** Re-evaluate state after `readOnly` flips. */
  refresh(): void {
    this.notify();
  }

  // -- baseline --

  private takeSnapshot(): Snapshot {
    return buildSnapshot(this.ornate.exportByLayer());
  }

  private cancelScheduledRebase(): void {
    if (this.rebaseTimer !== undefined) {
      clearTimeout(this.rebaseTimer);
      this.rebaseTimer = undefined;
    }
  }

  /**
   * Re-capture only the external metadata of the baseline. Call right before a mutation that also
   * changes external state (e.g. delete removes `shapeRuleGroups` entries) so undo can restore it.
   */
  refreshMeta(): void {
    this.baselineMeta = this.adapter.captureMeta?.();
  }

  /** Make the current canvas the baseline without recording anything. */
  rebase(): void {
    this.cancelScheduledRebase();
    this.baseline = this.takeSnapshot();
    this.baselineMeta = this.adapter.captureMeta?.();
  }

  /**
   * Debounced rebase for system changes (hydration, imports, rule tints, autosaves). Bursts are
   * coalesced (a 5k-shape load would otherwise export the canvas after every import chunk) with a
   * max wait so continuous activity still syncs. A user `commit` that arrives first cancels it so
   * the user's change is diffed against the pre-change baseline.
   */
  scheduleRebase(): void {
    // A rebase mid-batch would move the baseline and drop the batch's earlier changes.
    if (this.applying || this.batchDepth > 0) return;
    const now = this.now();
    if (this.rebaseTimer === undefined) {
      this.rebaseFirstScheduledAt = now;
    } else {
      clearTimeout(this.rebaseTimer);
    }
    const waited = now - this.rebaseFirstScheduledAt;
    const delay = Math.max(0, Math.min(REBASE_DEBOUNCE_MS, REBASE_MAX_WAIT_MS - waited));
    this.rebaseTimer = setTimeout(() => {
      this.rebaseTimer = undefined;
      this.rebase();
    }, delay);
  }

  /** Housekeeping on an existing node must not adopt a drag or other edit still in progress. */
  adoptSystemAttrs(node: Konva.Node, keys: readonly string[]) {
    if (!this.baseline || this.applying) return;
    const key = indexLiveNodes(this.ornate).keyOf.get(node);
    const record = key && this.baseline.nodes.get(key);
    if (!record) return;
    const attrs = cleanAttrs(Object.fromEntries(keys.map((name) => [name, node.attrs[name]])));
    this.baseline.nodes.set(key, { ...record, attrs: { ...record.attrs, ...attrs } });
  }

  /**
   * System-created nodes (hydration): record them in the baseline as they are now, so the next
   * user step neither adds nor removes them.
   */
  adoptSystemNodes(nodes: readonly Konva.Node[]): void {
    if (!this.baseline || this.applying || this.batchDepth > 0) return;
    if (nodes.length === 0) return;

    const { keyOf } = indexLiveNodes(this.ornate);
    const touchedParents = new Map<string, Konva.Container>();

    const collectDescendants = (n: Konva.Node, list: Konva.Node[]) => {
      list.push(n);
      if (
        "getChildren" in n &&
        typeof (n as Konva.Container).getChildren === "function" &&
        n.attrs.type !== "FILE_URL"
      ) {
        for (const child of (n as Konva.Container).getChildren()) {
          collectDescendants(child, list);
        }
      }
    };
    const allNodes: Konva.Node[] = [];
    for (const node of nodes) {
      collectDescendants(node, allNodes);
    }

    for (const node of allNodes) {
      if (node.attrs.preventSerialize) continue;
      const key = keyOf.get(node);
      if (!key) continue;

      const parent = node.getParent();
      let parentKey: string;
      const layerEntry = parent
        ? Object.entries(this.ornate.layers).find(([, l]) => l === parent)
        : undefined;
      if (layerEntry) {
        parentKey = layerParentKey(layerEntry[0]);
      } else if (parent) {
        parentKey = keyOf.get(parent) ?? layerParentKey("main");
      } else {
        parentKey = layerParentKey("main");
      }

      if (parent) {
        touchedParents.set(parentKey, parent);
      }

      let attrs: Record<string, unknown> = {};
      try {
        attrs = cleanAttrs(node.toObject().attrs);
      } catch {
        attrs = cleanAttrs(node.attrs);
      }

      this.baseline.nodes.set(key, {
        key,
        parentKey,
        className: node.getClassName(),
        attrs,
      });
    }

    for (const [pKey, pContainer] of touchedParents.entries()) {
      const children = pContainer.getChildren().filter((c) => !c.attrs.preventSerialize);
      const childKeys = children
        .map((c) => keyOf.get(c))
        .filter((k): k is string => k !== undefined && this.baseline!.nodes.has(k));
      this.baseline.order.set(pKey, childKeys);
    }
  }

  /** Forget all steps (page flip, explode pages, blueprint switch, reset, load). */
  barrier(): void {
    this.closeBatch();
    this.undoStack = [];
    this.redoStack = [];
    this.rebase();
    this.notify();
  }

  // -- recording --

  /**
   * Group several commits (bulk adds) into one undo step. Every `beginBatch` needs a matching
   * `endBatch`; the outermost label names the step. Undo, redo and `barrier` close an open batch.
   */
  beginBatch(label: string): void {
    if (this.batchDepth === 0) this.batchLabel = label;
    this.batchDepth++;
  }

  endBatch(): boolean {
    if (this.batchDepth === 0) return false;
    this.batchDepth--;
    if (this.batchDepth > 0) return false;
    const label = this.batchLabel ?? "";
    this.batchLabel = undefined;
    return this.commit(label);
  }

  private flushBatch(): void {
    if (this.batchDepth === 0) return;
    const label = this.batchLabel ?? "";
    this.closeBatch();
    this.commit(label);
  }

  private closeBatch(): void {
    this.batchDepth = 0;
    this.batchLabel = undefined;
  }

  /** Record everything that changed since the baseline as one undo step. */
  commit(label: string): boolean {
    if (this.applying || this.batchDepth > 0) return false;
    if (!this.enabled || !this.baseline) {
      this.rebase();
      return false;
    }
    this.cancelScheduledRebase();
    const next = this.takeSnapshot();
    const diff = diffSnapshots(this.baseline, next);
    const metaAfter = this.adapter.captureMeta?.();
    if (isEmptyDiff(diff)) {
      this.baseline = next;
      this.baselineMeta = metaAfter;
      return false;
    }

    const time = this.now();
    const last = this.undoStack[this.undoStack.length - 1];
    const windowMs = this.options.coalesceMs ?? HISTORY_COALESCE_MS;
    if (
      last &&
      last.label === label &&
      time - last.time < windowMs &&
      !diffHasStructuralChange(last.diff) &&
      !diffHasStructuralChange(diff) &&
      sameKeys(last.diff, diff)
    ) {
      last.diff = composeDiffs(last.diff, diff);
      last.time = time;
      last.metaAfter = metaAfter;
      if (isEmptyDiff(last.diff)) {
        this.undoStack.pop();
      }
    } else {
      this.undoStack.push({
        label,
        diff,
        time,
        metaBefore: this.baselineMeta,
        metaAfter,
      });
      const max = this.options.maxSteps ?? HISTORY_MAX_STEPS;
      if (this.undoStack.length > max) {
        this.undoStack.splice(0, this.undoStack.length - max);
      }
    }
    this.redoStack = [];
    this.baseline = next;
    this.baselineMeta = metaAfter;
    this.notify();
    this.userEditListener?.();
    return true;
  }

  private userEditListener: (() => void) | undefined;

  /**
   * Called whenever a user mutation is recorded as an undo step (never for system saves,
   * hydration or undo/redo). Lets the app tell real edits from housekeeping. One listener.
   */
  setUserEditListener(listener: (() => void) | undefined): void {
    this.userEditListener = listener;
  }

  // -- undo / redo --

  /** Attach effects to the most recent undo step. Returns false when there is none to attach to. */
  attachToLastStep(effects: StepEffects): boolean {
    const last = this.undoStack[this.undoStack.length - 1];
    if (!this.enabled || !last) return false;
    last.effects = { ...last.effects, ...effects };
    return true;
  }

  undo(): boolean {
    return this.step("undo");
  }

  redo(): boolean {
    return this.step("redo");
  }

  private step(direction: HistoryDirection): boolean {
    if (this.applying || !this.enabled) return false;
    // An open batch becomes a regular step first, so undo reverts exactly what was added so far.
    this.flushBatch();
    const from = direction === "undo" ? this.undoStack : this.redoStack;
    const to = direction === "undo" ? this.redoStack : this.undoStack;
    const entry = from.pop();
    if (!entry) return false;
    // A pending system rebase is superseded by the full rebase after this step.
    this.cancelScheduledRebase();
    const endSpan = perfSpan(`canvas:${direction}`);

    let applied = false;
    this.applying = true;
    try {
      const diff = direction === "undo" ? invertDiff(entry.diff) : entry.diff;
      const meta = direction === "undo" ? entry.metaBefore : entry.metaAfter;
      const info = { direction, label: entry.label, diff };
      this.adapter.applyMeta?.(meta, info);
      const result = applyDiff(this.ornate, diff, {
        isHydratedChild: this.adapter.isHydratedChild,
      });
      shortcutDebugLog(
        `history ${direction} "${entry.label}": added=[${result.addedKeys}] changed=[${result.changedKeys.map(
          (k) => {
            const c = diff.nodes.get(k);
            return c?.kind === "change" ? `${k}{${Object.keys(c.attrs)}}` : k;
          }
        )}] removed=[${result.removedKeys}]`
      );
      this.selectTouched(result, diff);
      this.adapter.onApplied?.({ ...info, result });
      to.push(entry);
      applied = true;
    } catch (err) {
      log.error("Undo/redo failed; clearing history to stay consistent", err);
      this.undoStack = [];
      this.redoStack = [];
    } finally {
      this.applying = false;
    }
    this.rebase();
    this.notify();
    // Persist the new canvas state; `source: "history"` keeps this out of the history/rebase path.
    this.ornate.emitSaveEvent({ source: "history" });
    this.refreshSelectionBox();
    if (direction === "redo" && applied) {
      try {
        entry.effects?.onRedo?.();
      } catch (err) {
        log.error("Redo effect failed", err);
      }
    }
    endSpan();
    return true;
  }

  /**
   * Restored nodes can change size right after a step (rule tints, stroke styling, PDF pixels), so
   * the selection box is re-measured now and once more on the next frame.
   */
  private refreshSelectionBox(): void {
    const transformer = this.ornate.transformer;
    if (!transformer || transformer.nodes().length === 0) return;
    transformer.forceUpdate();
    if (typeof requestAnimationFrame === "function") {
      requestAnimationFrame(() => {
        if (transformer.nodes().length > 0) transformer.forceUpdate();
        transformer.getLayer()?.batchDraw();
      });
    }
  }

  /**
   * Undo/redo selects a shape only when the step created it or moved/reshaped it (so the user
   * sees what came back). Style, lock, z-order and rename steps leave the selection alone.
   */
  private selectTouched(result: ApplyResult, diff: SnapshotDiff): void {
    const transformer = this.ornate.transformer;
    if (!transformer) return;
    const live = indexLiveNodes(this.ornate);
    const selectable = new Set<Konva.Node>();
    for (const [key, change] of diff.nodes) {
      const node = live.byKey.get(key);
      if (!node) continue;
      if (
        change.kind === "add" ||
        change.kind === "replace" ||
        (change.kind === "change" && changesGeometry(change))
      ) {
        selectable.add(node);
      }
    }
    const touched = new Set<Konva.Node>(result.touchedNodes.filter((n) => selectable.has(n)));
    const keepSelection = () => {
      // Nothing qualifies: keep the selection, minus shapes this step just removed.
      const current = transformer.nodes();
      const alive = current.filter((node) => node.getStage());
      if (alive.length !== current.length) transformer.setSelectedNodes(alive as never);
    };
    if (touched.size === 0) {
      keepSelection();
      return;
    }
    const picked = [...touched].filter((node) => {
      // The Group a drawing tool creates around shapes drawn on a file shares that file's id.
      // Selecting it would make Delete treat it as the file (and cascade to its annotations);
      // the shapes inside it are what the step actually touched.
      if (isToolWrapperGroup(node)) return false;
      const parentFileId = node.attrs.parentFileId;
      const parentAsset = node.attrs.parentAssetShapeId;
      if (parentFileId === undefined && parentAsset === undefined) return true;
      // Attached overlays ride along with their host; only select them on their own.
      const host = [...touched].some(
        (other) =>
          other !== node &&
          (String(other.id()) === String(parentFileId) ||
            String(other.id()) === String(parentAsset))
      );
      return !host;
    });
    if (picked.length === 0) {
      keepSelection();
      return;
    }
    transformer.setSelectedNodes(picked as never);
  }

  /** Test/diagnostic helper. */
  get size(): { undo: number; redo: number } {
    return { undo: this.undoStack.length, redo: this.redoStack.length };
  }

  destroy(): void {
    this.cancelScheduledRebase();
    this.listeners.clear();
  }
}

/** Attributes whose change means a shape moved or was reshaped. */
const GEOMETRY_ATTRS: ReadonlySet<string> = new Set([
  "x",
  "y",
  "points",
  "width",
  "height",
  "radius",
  "radiusX",
  "radiusY",
  "rotation",
  "scaleX",
  "scaleY",
  "offsetX",
  "offsetY",
]);

function changesGeometry(change: Extract<NodeChange, { kind: "change" }>): boolean {
  return (
    change.parent !== undefined || Object.keys(change.attrs).some((k) => GEOMETRY_ATTRS.has(k))
  );
}

function isToolWrapperGroup(node: Konva.Node): boolean {
  if (node.attrs.type !== "GROUP") return false;
  if (node.attrs.wrapsFileId) return true;
  const id = node.attrs.id;
  if (id === undefined || id === null || id === "") return false;
  return (
    node
      .getParent()
      ?.getChildren()
      .some((sibling) => sibling !== node && sibling.attrs.id === id) ?? false
  );
}

function sameKeys(a: SnapshotDiff, b: SnapshotDiff): boolean {
  if (a.nodes.size !== b.nodes.size) return false;
  for (const k of a.nodes.keys()) {
    if (!b.nodes.has(k)) return false;
  }
  return true;
}
