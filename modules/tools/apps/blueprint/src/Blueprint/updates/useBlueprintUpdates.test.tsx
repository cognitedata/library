import { updatesTabRequestAtom } from "@/Blueprint/Sidebar/state";
import type { BlueprintDefinition } from "@/Blueprint/typings";
import { createBlueprintHistoryAdapter } from "@/Blueprint/utils/canvas-history-adapter";
import { HISTORY_LABELS } from "@/ornate/history/labels";
import { LOCKED_REASON } from "@/ornate/lock/frozen";
import type { CogniteOrnate } from "@/ornate/ornate";
import { sheetCopyView } from "@/ornate/shapes/file-url/sheet-copy-view";
import { makeBlueprintDefinition, makeRuleGroup } from "@/test-utils/factories";
import { renderHookWithProviders } from "@/test-utils/renderWithProviders";
import type { CogniteClient } from "@cognite/sdk";
import { act, renderHook, waitFor } from "@testing-library/react";
import Konva from "konva";
import type { MutableRefObject } from "react";
import { useRecoilValue } from "recoil";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

// Sheets whose page content is still being loaded, as `FileURL` tracks them.
const loadingSheets = vi.hoisted(() => new Set<unknown>());
vi.mock("@/ornate/shapes/file-url/file-url", async (importOriginal) => {
  const actual = await importOriginal<typeof import("@/ornate/shapes/file-url/file-url")>();
  return {
    ...actual,
    isFileUrlLoadInFlight: (node: unknown) =>
      loadingSheets.has(node) || actual.isFileUrlLoadInFlight(node as never),
  };
});

// The "after" page of a new document version loads a PDF; the rasterizer is stubbed.
vi.mock("@/ornate/shapes/file-url/pdf-to-image", async (importOriginal) => {
  const actual = await importOriginal<typeof import("@/ornate/shapes/file-url/pdf-to-image")>();
  return {
    ...actual,
    pdfToImage: vi.fn().mockResolvedValue({
      image: Object.assign(new Image(), { width: 100, height: 100 }),
      pdf: { numPages: 1 } as never,
      injectedStyleEls: [],
      rasterWidth: 100,
      rasterHeight: 100,
      unscaledPageWidth: 100,
      unscaledPageHeight: 100,
    }),
    pdfRegionToImage: vi.fn(),
    releaseOwnedPdfDocument: vi.fn().mockResolvedValue(undefined),
  };
});

import { createAnnotationUpdateSource } from "./annotation-source";
import { updateRowId } from "./blueprint-updates";
import { createFileVersionSource } from "./file-version-source";
import { REVIEW_OVERLAY_LAYER_NAME } from "./review-overlay";
import { useSheetUpdateCheck } from "./sheet-update-check";
import { annotationFor } from "./test-fixtures";
import {
  type TestAnnotation,
  addTestSheet,
  boxIdsOf,
  createTestCanvas,
  fakeCdfReads,
  hydrateTestBox,
} from "./test-fixtures";
import type { BlueprintUpdateSource, ShapeRuleGroups } from "./types";
import { readDeclinedUpdates } from "./update-notice-storage";
import { type UseBlueprintUpdatesOptions, useBlueprintUpdates } from "./useBlueprintUpdates";

const FILE = "068-195-0406_Rev5.pdf";
const OTHER_FILE = "068-195-0407_Rev2.pdf";
const BLUEPRINT_ID = "bp-updates";
const RELINKED = "sheet-a-relinked-shape-sheet-a";
const GONE = "sheet-a-gone-shape-sheet-a";
const NEW = "sheet-a-new-shape-sheet-a";

type ToastOptions = Parameters<UseBlueprintUpdatesOptions["showToast"]>[0];
type Props = Partial<UseBlueprintUpdatesOptions>;

/** Sheet A in CDF now: one asset changed, one box removed, one annotation added. */
const CHANGED: TestAnnotation[] = [
  { edge: "kept" },
  { edge: "relinked", x: 0.4, asset: "P-1A", text: "Pump 1A" },
  { edge: "new", x: 0.2, y: 0.6 },
];
const UNCHANGED: TestAnnotation[] = [
  { edge: "kept" },
  { edge: "relinked", x: 0.4, asset: "P-1" },
  { edge: "gone", x: 0.7 },
];

const rowId = (key: string, group = "added") => updateRowId("sheet-a", `annotations:${group}`, key);
const ADDED_ID = rowId("new:asset-new");
const REMOVED_ID = rowId(GONE, "removed");

describe("useBlueprintUpdates", () => {
  let ornate: CogniteOrnate;
  let blueprintRef: MutableRefObject<BlueprintDefinition | undefined>;
  let shapeRuleGroupsRef: MutableRefObject<ShapeRuleGroups | undefined>;
  let showToast: ReturnType<typeof vi.fn<(toast: ToastOptions) => string>>;
  let hideToast: ReturnType<typeof vi.fn<(id: string) => void>>;

  beforeEach(() => {
    sessionStorage.clear();
    localStorage.clear();
    ornate = createTestCanvas("use-blueprint-updates-host");
    const sheet = addTestSheet(ornate, { id: "sheet-a", file: FILE });
    hydrateTestBox(ornate, sheet, { edge: "kept" });
    hydrateTestBox(ornate, sheet, { edge: "relinked", x: 0.4, asset: "P-1" });
    hydrateTestBox(ornate, sheet, { edge: "gone", x: 0.7 });
    blueprintRef = {
      current: makeBlueprintDefinition({
        externalId: BLUEPRINT_ID,
        ruleGroups: [
          makeRuleGroup({ id: "g-all" }),
          makeRuleGroup({ id: "g-p1", tags: ["P-1"] }),
          makeRuleGroup({ id: "g-p1a", tags: ["P-1A"] }),
        ],
        shapeRuleGroups: { [RELINKED]: ["g-all", "g-p1"], [GONE]: ["g-all"] },
      }),
    };
    shapeRuleGroupsRef = { current: blueprintRef.current?.shapeRuleGroups };
    // Like BlueprintPage once it re-rendered: both refs follow the blueprint's rule groups.
    ornate.history.setAdapter(
      createBlueprintHistoryAdapter({
        getShapeRuleGroups: () => shapeRuleGroupsRef.current,
        updateShapeRuleGroups: (updater) => {
          const current = blueprintRef.current;
          if (!current) return;
          blueprintRef.current = { ...current, shapeRuleGroups: updater(current.shapeRuleGroups) };
          shapeRuleGroupsRef.current = blueprintRef.current.shapeRuleGroups;
        },
      })
    );
    ornate.history.rebase();
    let toastCount = 0;
    showToast = vi.fn<(toast: ToastOptions) => string>(() => `toast-${++toastCount}`);
    hideToast = vi.fn<(id: string) => void>();
  });

  afterEach(() => {
    vi.restoreAllMocks();
    ornate.destroy();
    document.body.innerHTML = "";
  });

  const renderUpdates = (
    annotationsByFile: Record<string, TestAnnotation[]> = { [FILE]: CHANGED },
    initial: Props = {},
    sources?: BlueprintUpdateSource[]
  ) => {
    const reads = fakeCdfReads(annotationsByFile);
    const resolvedSources = sources ?? [createAnnotationUpdateSource(reads)];
    const onShapesRemoved = vi.fn();
    const onShowUpdates = vi.fn();
    const view = renderHookWithProviders(
      (props: Props) => ({
        updates: useBlueprintUpdates({
          blueprintId: BLUEPRINT_ID,
          canEdit: true,
          ready: true,
          ornate,
          blueprintRef,
          shapeRuleGroupsRef,
          showToast,
          hideToast,
          onShapesRemoved,
          onShowUpdates,
          sources: resolvedSources,
          ...props,
        }),
        request: useRecoilValue(updatesTabRequestAtom),
      }),
      { initialProps: initial }
    );
    return { ...view, reads, onShapesRemoved, onShowUpdates };
  };

  const toasts = () => showToast.mock.calls.map(([toast]) => toast);

  /** Renders the hook and waits for the check that runs on open. */
  const openChecked = async (
    annotationsByFile: Record<string, TestAnnotation[]> = { [FILE]: CHANGED },
    sources?: BlueprintUpdateSource[]
  ) => {
    const view = renderUpdates(annotationsByFile, {}, sources);
    await waitFor(() => expect(view.result.current.updates.checked).toBe(true));
    return view;
  };

  const newKeys = (view: { result: { current: { updates: { sheets: unknown } } } }) =>
    (
      view.result.current.updates.sheets as {
        newRows: { row: { key: string } }[];
      }[]
    ).flatMap((sheet) => sheet.newRows.map((row) => row.row.key));

  const accept = (
    view: { result: { current: { updates: { accept: (ids: string[]) => Promise<void> } } } },
    ...ids: string[]
  ) => act(async () => view.result.current.updates.accept(ids));

  describe("the check on open", () => {
    it("runs once the blueprint has loaded and lists the changes, with no toast", async () => {
      const { result, reads, rerender } = renderUpdates({ [FILE]: CHANGED }, { ready: false });
      await act(async () => {});
      expect(reads.fetchAnnotations).not.toHaveBeenCalled();
      expect(result.current.updates.checked).toBe(false);

      rerender({ ready: true });

      await waitFor(() => expect(result.current.updates.checked).toBe(true));
      expect(reads.fetchAnnotations).toHaveBeenCalledTimes(1);
      expect(result.current.updates.newCount).toBe(3);
      expect(result.current.updates.lastChecked).toBeTypeOf("number");
      expect(result.current.updates.checking).toBe(false);
      expect(showToast).not.toHaveBeenCalled();
    });

    it("runs on every open of the blueprint, not once per session", async () => {
      const first = await openChecked();
      first.unmount();

      const second = await openChecked();

      expect(second.reads.fetchAnnotations).toHaveBeenCalledTimes(1);
      expect(second.result.current.updates.newCount).toBe(3);
    });

    it("never runs for viewers, who get no entry points and no sheet check either", async () => {
      const { result, reads, onShowUpdates } = renderUpdates(
        { [FILE]: CHANGED },
        { canEdit: false }
      );
      const sheetCheck = renderHook(() => useSheetUpdateCheck(ornate));

      act(() => result.current.updates.review());

      await act(async () => {});
      expect(reads.fetchAnnotations).not.toHaveBeenCalled();
      expect(onShowUpdates).not.toHaveBeenCalled();
      expect(result.current.request).toBeUndefined();
      expect(result.current.updates.checked).toBe(false);
      expect(sheetCheck.result.current).toBeUndefined();
    });

    it("says nothing when the blueprint is up to date", async () => {
      const { result } = await openChecked({ [FILE]: UNCHANGED });

      expect(result.current.updates.sheets).toEqual([]);
      expect(result.current.updates.newCount).toBe(0);
      expect(showToast).not.toHaveBeenCalled();
    });

    it("is cancelled, and shows nothing, when the user leaves the blueprint", async () => {
      let resolveRead: (value: []) => void = () => {};
      const reads = fakeCdfReads({});
      reads.fetchAnnotations.mockImplementation(
        () =>
          new Promise((resolve) => {
            resolveRead = resolve;
          })
      );
      const { unmount } = renderUpdates({}, {}, [createAnnotationUpdateSource(reads)]);
      await waitFor(() => expect(reads.fetchAnnotations).toHaveBeenCalled());
      const { signal } = reads.fetchAnnotations.mock.calls[0][1];

      unmount();
      await act(async () => resolveRead([]));

      expect(signal?.aborted).toBe(true);
      expect(showToast).not.toHaveBeenCalled();
    });

    it("doesn't toast when the check on open fails, but does when Refresh fails", async () => {
      const view = await openChecked({ [FILE]: UNCHANGED });
      vi.spyOn(ornate.layers.main, "find").mockImplementation(() => {
        throw new Error("boom");
      });

      await act(async () => view.result.current.updates.refresh());

      expect(showToast).toHaveBeenCalledWith({
        title: "Couldn't check for updates",
        variant: "error",
      });
    });
  });

  describe("entry points", () => {
    it("open the Updates tab and check again from the toolbar", async () => {
      const { result, reads, onShowUpdates } = await openChecked();
      expect(reads.fetchAnnotations).toHaveBeenCalledTimes(1);

      act(() => result.current.updates.review());

      expect(onShowUpdates).toHaveBeenCalledTimes(1);
      expect(result.current.request?.nonce).toBeGreaterThan(0);
      expect(result.current.request?.sheetId).toBeUndefined();
      await waitFor(() => expect(reads.fetchAnnotations).toHaveBeenCalledTimes(2));
    });

    it("open the tab scrolled to the sheet from the sheet's menu", async () => {
      addTestSheet(ornate, { id: "sheet-b", file: OTHER_FILE, x: 1200 });
      const { result, onShowUpdates } = await openChecked({
        [FILE]: CHANGED,
        [OTHER_FILE]: [{ edge: "b-new" }],
      });
      const sheetCheck = renderHook(() => useSheetUpdateCheck(ornate));

      act(() => sheetCheck.result.current?.("sheet-b"));

      expect(onShowUpdates).toHaveBeenCalledTimes(1);
      expect(result.current.request).toMatchObject({ sheetId: "sheet-b" });
      await waitFor(() => expect(result.current.updates.checking).toBe(false));
    });

    it("ask again for the same sheet with a new request", async () => {
      const { result } = await openChecked();

      act(() => result.current.updates.review({ sheetId: "sheet-a" }));
      const first = result.current.request?.nonce;
      act(() => result.current.updates.review({ sheetId: "sheet-a" }));

      expect(result.current.request?.nonce).toBeGreaterThan(first ?? 0);
    });

    it("number their requests across blueprints, so the next blueprint's first request is new", async () => {
      const first = await openChecked();
      act(() => first.result.current.updates.review());
      const firstNonce = first.result.current.request?.nonce ?? 0;
      first.unmount();

      // The atom outlives the hook; a second blueprint opens with the first one's request in it.
      const second = await openChecked();
      act(() => second.result.current.updates.review());

      expect(firstNonce).toBeGreaterThan(0);
      expect(second.result.current.request?.nonce).toBeGreaterThan(firstNonce);
    });

    it("withdraws the sheet menus' check when it unmounts", () => {
      const { unmount } = renderUpdates();
      const sheetCheck = renderHook(() => useSheetUpdateCheck(ornate));
      expect(sheetCheck.result.current).toBeTypeOf("function");

      act(() => unmount());

      sheetCheck.rerender();
      expect(sheetCheck.result.current).toBeUndefined();
    });
  });

  describe("accepting", () => {
    it("applies one change right away as one undo step, and its row goes away", async () => {
      const view = await openChecked();
      const before = boxIdsOf(ornate, "sheet-a");

      await accept(view, ADDED_ID);

      expect(boxIdsOf(ornate, "sheet-a")).toEqual([...before, NEW].sort());
      expect(ornate.history.getState()).toMatchObject({
        undoDepth: 1,
        undoLabel: HISTORY_LABELS.updateAnnotations,
      });
      await waitFor(() => expect(newKeys(view)).not.toContain("new:asset-new"));
      expect(view.result.current.updates.newCount).toBe(2);
      const applied = toasts().find((toast) => toast.title === "Updated 1 sheet");
      expect(applied).toMatchObject({ variant: "success", action: { label: "Undo" } });
    });

    it("accepts everything as one undo step, with Undo in a toast", async () => {
      const view = await openChecked();
      const before = boxIdsOf(ornate, "sheet-a");

      await act(async () => view.result.current.updates.acceptAll());

      expect(ornate.history.getState().undoDepth).toBe(1);
      expect(boxIdsOf(ornate, "sheet-a")).toEqual(["sheet-a-kept-shape-sheet-a", NEW, RELINKED]);
      expect(view.onShapesRemoved).toHaveBeenCalledWith(new Set([GONE]));
      expect(view.result.current.updates.sheets).toEqual([]);
      expect(view.result.current.updates.newCount).toBe(0);

      const applied = toasts().find((toast) => toast.title === "Updated 1 sheet");
      act(() => applied?.action?.onClick());
      expect(ornate.history.getState().undoDepth).toBe(0);
      expect(boxIdsOf(ornate, "sheet-a")).toEqual(before);
    });

    it("applies all the changes of one sheet with Accept all on the sheet", async () => {
      addTestSheet(ornate, { id: "sheet-b", file: OTHER_FILE, x: 1200 });
      const view = await openChecked({ [FILE]: CHANGED, [OTHER_FILE]: [{ edge: "b-new" }] });

      await act(async () => view.result.current.updates.acceptSheet("sheet-a"));

      expect(boxIdsOf(ornate, "sheet-a")).toEqual(["sheet-a-kept-shape-sheet-a", NEW, RELINKED]);
      expect(boxIdsOf(ornate, "sheet-b")).toEqual([]);
      expect(view.result.current.updates.sheets.map((sheet) => sheet.id)).toEqual(["sheet-b"]);
    });

    it("gives a re-linked box the rule groups of each link through undo and redo", async () => {
      const view = await openChecked();

      await accept(view, rowId(`${RELINKED}:sp_assets:P-1A`, "assetChanged"));
      expect(shapeRuleGroupsRef.current?.[RELINKED]).toEqual(["g-all", "g-p1a"]);

      act(() => {
        ornate.history.undo();
      });
      expect(ornate.stage.findOne(`#${RELINKED}`)?.getAttr("coreAssetExternalId")).toBe("P-1");
      expect(shapeRuleGroupsRef.current).toEqual({
        [RELINKED]: ["g-all", "g-p1"],
        [GONE]: ["g-all"],
      });

      act(() => {
        ornate.history.redo();
      });
      expect(ornate.stage.findOne(`#${RELINKED}`)?.getAttr("coreAssetExternalId")).toBe("P-1A");
      expect(shapeRuleGroupsRef.current?.[RELINKED]).toEqual(["g-all", "g-p1a"]);
    });

    it("never applies a locked box's change, which is listed as blocked", async () => {
      ornate.stage.findOne(`#${GONE}`)?.setAttr("locked", true);
      const view = await openChecked();
      const gone = view.result.current.updates.sheets[0].newRows.find(
        (row) => row.row.kind === "removed"
      );
      expect(gone?.row.blocked).toBe(LOCKED_REASON);
      expect(view.result.current.updates.newCount).toBe(2);

      await accept(view, gone?.id ?? "");

      expect(ornate.stage.findOne(`#${GONE}`)).toBeDefined();
      expect(ornate.history.getState().undoDepth).toBe(0);
    });

    it("shows progress until a change that needs preparing is ready", async () => {
      let finish!: () => void;
      const prepare = vi.fn(
        () =>
          new Promise<void>((resolve) => {
            finish = resolve;
          })
      );
      const apply = vi.fn(() => ({ touchedKeys: [], linkChanges: [], removedKeys: [] }));
      const source: BlueprintUpdateSource = {
        id: "test",
        historyLabel: "Test",
        detect: async () => ({
          changes: [
            {
              sourceId: "test",
              sheetId: "sheet-a",
              groups: [
                { id: "g", label: "G", rows: [{ key: "k", title: "K", kind: "added" as const }] },
              ],
              prepare,
              apply,
            },
          ],
          errors: [],
        }),
      };
      const view = await openChecked({}, [source]);

      let done: Promise<void> = Promise.resolve();
      act(() => {
        done = view.result.current.updates.accept([updateRowId("sheet-a", "test:g", "k")]);
      });
      const index = toasts().findIndex((toast) => toast.title === "Updating sheets…");
      expect(index).toBeGreaterThanOrEqual(0);
      await waitFor(() => expect(prepare).toHaveBeenCalled());
      expect(apply).not.toHaveBeenCalled();
      await act(async () => {
        finish();
        await done;
      });

      expect(hideToast).toHaveBeenCalledWith(showToast.mock.results[index].value);
      expect(apply).toHaveBeenCalledWith(expect.anything(), new Set(["k"]));
    });

    it("says everything is up to date when the blueprint no longer needs the changes", async () => {
      const view = await openChecked({
        [FILE]: [{ edge: "kept" }, { edge: "relinked", x: 0.4, asset: "P-1" }],
      });
      // The user deleted the box themselves after the check, and the list hasn't caught up yet.
      ornate.stage.findOne(`#${GONE}`)?.destroy();
      ornate.emitSaveEvent({ history: HISTORY_LABELS.delete });

      await accept(view, REMOVED_ID);

      expect(showToast).toHaveBeenCalledWith({
        title: "Everything is up to date",
        variant: "info",
      });
      expect(ornate.history.getState()).toMatchObject({
        undoDepth: 1,
        undoLabel: HISTORY_LABELS.delete,
      });
    });

    it("tells the user which sheets couldn't be updated", async () => {
      const failing: BlueprintUpdateSource = {
        id: "annotations",
        historyLabel: HISTORY_LABELS.updateAnnotations,
        detect: async () => ({
          changes: [
            {
              sourceId: "annotations",
              sheetId: "sheet-a",
              groups: [
                {
                  id: "added",
                  label: "Added",
                  rows: [{ key: "x", title: "X", kind: "added" as const }],
                },
              ],
              apply: () => {
                throw new Error("boom");
              },
            },
          ],
          errors: [],
        }),
      };
      const view = await openChecked({}, [failing]);

      await act(async () => view.result.current.updates.acceptAll());

      expect(showToast).toHaveBeenCalledWith(
        expect.objectContaining({ title: "Couldn't update 1 sheet", variant: "error" })
      );
      expect(toasts().some((toast) => toast.title === "Everything is up to date")).toBe(false);
    });

    it("says which boxes and sheets were skipped instead of 'everything is up to date'", async () => {
      const skipping: BlueprintUpdateSource = {
        id: "annotations",
        historyLabel: HISTORY_LABELS.updateAnnotations,
        detect: async () => ({
          changes: [
            {
              sourceId: "annotations",
              sheetId: "sheet-a",
              groups: [
                {
                  id: "added",
                  label: "Added",
                  rows: [{ key: "x", title: "X", kind: "added" as const }],
                },
              ],
              apply: () => ({
                touchedKeys: [],
                removedKeys: [],
                linkChanges: [],
                skippedLockedBoxes: 2,
                skippedReason: "changed",
              }),
            },
          ],
          errors: [],
        }),
      };
      const view = await openChecked({}, [skipping]);

      await act(async () => view.result.current.updates.acceptAll());

      expect(toasts()).toEqual(
        expect.arrayContaining([
          expect.objectContaining({ title: "Skipped 1 sheet", variant: "info" }),
          expect.objectContaining({ title: "Skipped: 2 locked boxes", variant: "info" }),
        ])
      );
      expect(toasts().some((toast) => toast.title === "Everything is up to date")).toBe(false);
    });
  });

  describe("declining", () => {
    it("moves the change to Declined, changes nothing on the sheet and drops it from the count", async () => {
      const view = await openChecked();
      const before = boxIdsOf(ornate, "sheet-a");

      act(() => view.result.current.updates.decline([ADDED_ID]));

      const [sheet] = view.result.current.updates.sheets;
      expect(sheet.declinedRows.map((row) => row.row.key)).toEqual(["new:asset-new"]);
      expect(sheet.newRows).toHaveLength(2);
      expect(view.result.current.updates.newCount).toBe(2);
      expect(boxIdsOf(ornate, "sheet-a")).toEqual(before);
      expect(ornate.history.getState().undoDepth).toBe(0);
      expect([...readDeclinedUpdates("test-project", BLUEPRINT_ID)]).toEqual([ADDED_ID]);
    });

    it("declines a whole sheet, or every new change, and keeps what was declined before", async () => {
      addTestSheet(ornate, { id: "sheet-b", file: OTHER_FILE, x: 1200 });
      const view = await openChecked({ [FILE]: CHANGED, [OTHER_FILE]: [{ edge: "b-new" }] });
      act(() => view.result.current.updates.decline([ADDED_ID]));

      act(() => view.result.current.updates.declineSheet("sheet-a"));
      expect(view.result.current.updates.sheets[0].declinedRows).toHaveLength(3);
      expect(view.result.current.updates.newCount).toBe(1);

      act(() => view.result.current.updates.declineAll());
      expect(view.result.current.updates.newCount).toBe(0);
      expect(view.result.current.updates.sheets[1].declinedRows).toHaveLength(1);
    });

    it("keeps the declined changes listed, without a count, when the blueprint is opened again", async () => {
      const first = await openChecked();
      act(() => first.result.current.updates.decline([ADDED_ID]));
      first.unmount();

      const second = await openChecked();

      const [sheet] = second.result.current.updates.sheets;
      expect(sheet.declinedRows.map((row) => row.row.key)).toEqual(["new:asset-new"]);
      expect(second.result.current.updates.newCount).toBe(2);
    });

    it("applies a declined change from Declined, and its row goes away", async () => {
      const view = await openChecked();
      act(() => view.result.current.updates.decline([ADDED_ID]));

      await accept(view, ADDED_ID);

      expect(boxIdsOf(ornate, "sheet-a")).toContain(NEW);
      expect(view.result.current.updates.sheets[0].declinedRows).toEqual([]);
      expect(ornate.history.getState().undoDepth).toBe(1);
    });

    it("brings an undone accept back in the section it came from", async () => {
      const view = await openChecked();
      act(() => view.result.current.updates.decline([ADDED_ID]));
      const removedId = REMOVED_ID;

      await accept(view, ADDED_ID);
      act(() => {
        ornate.history.undo();
      });
      await waitFor(() =>
        expect(view.result.current.updates.sheets[0].declinedRows.map((r) => r.row.key)).toEqual([
          "new:asset-new",
        ])
      );
      expect(view.result.current.updates.newCount).toBe(2);

      await accept(view, removedId);
      act(() => {
        ornate.history.undo();
      });
      await waitFor(() => expect(view.result.current.updates.newCount).toBe(3 - 1));
      expect(view.result.current.updates.sheets[0].newRows.map((row) => row.row.key)).toContain(
        GONE
      );
    });

    it("forgets declined changes the next check no longer finds", async () => {
      const view = await openChecked();
      act(() => view.result.current.updates.decline([ADDED_ID]));
      // The annotation is gone from CDF again: everything on the sheet matches.
      view.reads.fetchAnnotations.mockResolvedValue([]);
      ornate.stage.findOne(`#${GONE}`)?.destroy();
      ornate.emitSaveEvent({ history: HISTORY_LABELS.delete });
      view.reads.fileExists.mockResolvedValue(true);

      await act(async () => view.result.current.updates.refresh());

      expect(view.result.current.updates.sheets.flatMap((sheet) => sheet.declinedRows)).toEqual([]);
      expect([...readDeclinedUpdates("test-project", BLUEPRINT_ID)]).toEqual([]);
    });
  });

  describe("declined changes of sheets that could not be read", () => {
    it("are kept by a Refresh that couldn't read the sheet, and found again when it can", async () => {
      const view = await openChecked();
      act(() => view.result.current.updates.decline([ADDED_ID]));
      view.reads.fetchAnnotations.mockRejectedValue(new Error("offline"));

      await act(async () => view.result.current.updates.refresh());

      expect(view.result.current.updates.sheets[0].errors).toHaveLength(1);
      expect([...readDeclinedUpdates("test-project", BLUEPRINT_ID)]).toEqual([ADDED_ID]);

      view.reads.fetchAnnotations.mockImplementation(async (config) =>
        [{ edge: "kept" }, { edge: "new", x: 0.2, y: 0.6 }].map((input) =>
          annotationFor(config.id, input)
        )
      );
      await act(async () => view.result.current.updates.refresh());

      expect(view.result.current.updates.sheets[0].declinedRows.map((row) => row.id)).toEqual([
        ADDED_ID,
      ]);
    });

    it("are still dropped for a sheet that was read and no longer has the change", async () => {
      addTestSheet(ornate, { id: "sheet-b", file: OTHER_FILE, x: 1200 });
      const view = await openChecked({ [FILE]: CHANGED, [OTHER_FILE]: [{ edge: "b-new" }] });
      const bId = updateRowId("sheet-b", "annotations:added", "new:asset-b-new");
      act(() => view.result.current.updates.decline([ADDED_ID, bId]));
      expect([...readDeclinedUpdates("test-project", BLUEPRINT_ID)].sort()).toEqual(
        [ADDED_ID, bId].sort()
      );
      // Sheet B can't be read now; sheet A no longer differs for the declined change.
      view.reads.fetchAnnotations.mockImplementation(async (config) => {
        if (config.fileReference?.externalId === OTHER_FILE) throw new Error("offline");
        return [{ edge: "kept" }, { edge: "relinked", x: 0.4, asset: "P-1A" }].map((input) =>
          annotationFor(config.id, input)
        );
      });

      await act(async () => view.result.current.updates.refresh());

      expect([...readDeclinedUpdates("test-project", BLUEPRINT_ID)]).toEqual([bId]);
    });
  });

  describe("looking again after edits", () => {
    it("works the list out again from what the check read, without asking CDF", async () => {
      const view = await openChecked();
      expect(view.reads.fetchAnnotations).toHaveBeenCalledTimes(1);

      // The user deletes the box CDF wants removed: that change is done.
      ornate.stage.findOne(`#${GONE}`)?.destroy();
      ornate.emitSaveEvent({ history: HISTORY_LABELS.delete });

      await waitFor(() => expect(view.result.current.updates.newCount).toBe(2));
      expect(view.reads.fetchAnnotations).toHaveBeenCalledTimes(1);
      expect(newKeys(view)).not.toContain(GONE);

      act(() => {
        ornate.history.undo();
      });
      await waitFor(() => expect(view.result.current.updates.newCount).toBe(3));
      expect(view.reads.fetchAnnotations).toHaveBeenCalledTimes(1);
    });

    it("updates the list after the user's own apply, undo and redo", async () => {
      const view = await openChecked();
      await accept(view, ADDED_ID);
      expect(view.result.current.updates.newCount).toBe(2);

      act(() => {
        ornate.history.undo();
      });
      await waitFor(() => expect(view.result.current.updates.newCount).toBe(3));
      act(() => {
        ornate.history.redo();
      });
      await waitFor(() => expect(view.result.current.updates.newCount).toBe(2));
    });
  });

  describe("refresh", () => {
    it("checks CDF again and shows the new result while the old list stays", async () => {
      const view = await openChecked({ [FILE]: UNCHANGED });
      expect(view.result.current.updates.sheets).toEqual([]);
      view.reads.fetchAnnotations.mockResolvedValue([]);

      await act(async () => view.result.current.updates.refresh());

      expect(view.reads.fetchAnnotations).toHaveBeenCalledTimes(2);
      expect(view.result.current.updates.newCount).toBe(3);
    });
  });

  describe("a Refresh while a change is being accepted", () => {
    /** Every check hands out new change objects; only ones whose `prepare` ran can be applied. */
    const preparingSource = () => {
      const made: { prepared: boolean; apply: ReturnType<typeof vi.fn> }[] = [];
      let finishFirstPrepare: (() => void) | undefined;
      const source: BlueprintUpdateSource = {
        id: "test",
        historyLabel: "Test",
        detect: async () => {
          const state = { prepared: false, apply: vi.fn() };
          const index = made.push(state) - 1;
          state.apply.mockImplementation(() => {
            if (!state.prepared) throw new Error("applied without being prepared");
            return { touchedKeys: [], linkChanges: [], removedKeys: [] };
          });
          return {
            changes: [
              {
                sourceId: "test",
                sheetId: "sheet-a",
                groups: [
                  { id: "g", label: "G", rows: [{ key: "k", title: "K", kind: "added" as const }] },
                ],
                prepare: () =>
                  new Promise<void>((resolve) => {
                    const done = () => {
                      state.prepared = true;
                      resolve();
                    };
                    if (index === 0) finishFirstPrepare = done;
                    else done();
                  }),
                apply: state.apply,
              },
            ],
            errors: [],
          };
        },
      };
      return {
        source,
        made,
        preparing: () => finishFirstPrepare !== undefined,
        finishFirstPrepare: () => finishFirstPrepare?.(),
      };
    };

    it("applies the changes that were prepared, not the ones the Refresh brought", async () => {
      const { source, made, preparing, finishFirstPrepare } = preparingSource();
      const view = await openChecked({}, [source]);
      const id = updateRowId("sheet-a", "test:g", "k");

      let accepting: Promise<void> = Promise.resolve();
      act(() => {
        accepting = view.result.current.updates.accept([id]);
      });
      await waitFor(() => expect(preparing()).toBe(true));
      await act(async () => view.result.current.updates.refresh());
      expect(made).toHaveLength(2);
      await act(async () => {
        finishFirstPrepare();
        await accepting;
      });

      expect(made[0].apply).toHaveBeenCalledTimes(1);
      expect(made[1].apply).not.toHaveBeenCalled();
      expect(toasts().some((toast) => toast.title === "Couldn't update 1 sheet")).toBe(false);
    });
  });

  describe("looking again beyond history steps", () => {
    it("works the list out again after a system save that records no history step", async () => {
      const view = await openChecked();
      expect(view.result.current.updates.newCount).toBe(3);

      // E.g. the sheet copy maintenance, or an edit past the undo limit: no step, only a save.
      ornate.stage.findOne(`#${GONE}`)?.destroy();
      ornate.emitSaveEvent();

      await waitFor(() => expect(view.result.current.updates.newCount).toBe(2));
      expect(view.reads.fetchAnnotations).toHaveBeenCalledTimes(1);
    });

    it("checks a sheet added after the check, and only that sheet", async () => {
      const view = await openChecked({ [FILE]: CHANGED, [OTHER_FILE]: [{ edge: "b-new" }] });
      expect(view.reads.fetchAnnotations).toHaveBeenCalledTimes(1);
      expect(view.result.current.updates.sheets.map((sheet) => sheet.id)).toEqual(["sheet-a"]);

      addTestSheet(ornate, { id: "sheet-b", file: OTHER_FILE, x: 1200 });
      ornate.emitSaveEvent({ history: HISTORY_LABELS.addDocument });

      await waitFor(() =>
        expect(view.result.current.updates.sheets.map((sheet) => sheet.id)).toEqual([
          "sheet-a",
          "sheet-b",
        ])
      );
      expect(view.reads.fetchAnnotations).toHaveBeenCalledTimes(2);
      expect(view.reads.fetchAnnotations.mock.calls[1][0].fileReference?.externalId).toBe(
        OTHER_FILE
      );
      expect(view.result.current.updates.newCount).toBe(4);
      // It is checked once, not again on every later event.
      ornate.emitSaveEvent();
      await act(async () => new Promise((resolve) => setTimeout(resolve, 400)));
      expect(view.reads.fetchAnnotations).toHaveBeenCalledTimes(2);
    });

    it("waits for a new sheet to load, then checks it", async () => {
      const view = await openChecked({ [FILE]: CHANGED, [OTHER_FILE]: [{ edge: "b-new" }] });
      const sheetB = addTestSheet(ornate, {
        id: "sheet-b",
        file: OTHER_FILE,
        x: 1200,
        loaded: false,
      });
      ornate.emitSaveEvent();
      await act(async () => new Promise((resolve) => setTimeout(resolve, 400)));
      expect(view.reads.fetchAnnotations).toHaveBeenCalledTimes(1);

      // The page content arrives: the sheet is readable.
      const content = new Konva.Group({ name: "pdf-content", width: 1000, height: 800 });
      content.add(new Konva.Image({ image: undefined, width: 1000, height: 800 }));
      sheetB.add(content);
      ornate.stage.fire("fileUrlRasterReady");

      await waitFor(() =>
        expect(view.result.current.updates.sheets.map((sheet) => sheet.id)).toContain("sheet-b")
      );
      expect(view.result.current.updates.sheets.find((s) => s.id === "sheet-b")?.errors).toEqual(
        []
      );
    });

    it("checks a sheet again that was still loading when the check ran, once it has loaded", async () => {
      ornate.stage.findOne("#sheet-a")?.destroy();
      const sheetA = addTestSheet(ornate, { id: "sheet-a", file: FILE, loaded: false });
      loadingSheets.add(sheetA);
      const view = await openChecked({ [FILE]: CHANGED });
      expect(view.result.current.updates.sheets[0].errors).toEqual([
        expect.stringContaining("still loading"),
      ]);

      const content = new Konva.Group({ name: "pdf-content", width: 1000, height: 800 });
      content.add(new Konva.Image({ image: undefined, width: 1000, height: 800 }));
      sheetA.add(content);
      loadingSheets.delete(sheetA);
      ornate.stage.fire("fileUrlRasterReady");

      await waitFor(() => expect(view.result.current.updates.sheets[0].errors).toEqual([]));
      expect(view.reads.fetchAnnotations).toHaveBeenCalledTimes(1);
    });

    it("doesn't check anything on zoom-driven re-rasters when no sheet is waiting", async () => {
      const view = await openChecked();
      const fetches = view.reads.fetchAnnotations.mock.calls.length;

      ornate.stage.fire("fileUrlRasterReady");
      await act(async () => new Promise((resolve) => setTimeout(resolve, 400)));

      expect(view.reads.fetchAnnotations).toHaveBeenCalledTimes(fetches);
    });
  });

  describe("highlights on the sheets", () => {
    const overlayLayer = () =>
      ornate.stage.getLayers().find((layer) => layer.name() === REVIEW_OVERLAY_LAYER_NAME);

    it("are drawn only while the Updates tab is open, and gone when it closes", async () => {
      const view = await openChecked();
      expect(overlayLayer()).toBeUndefined();

      act(() => view.result.current.updates.setTabOpen(true));
      await waitFor(() =>
        expect(overlayLayer()?.find(".updates-review-box").length).toBeGreaterThanOrEqual(3)
      );
      expect(ornate.history.getState().undoDepth).toBe(0);

      act(() => view.result.current.updates.setTabOpen(false));
      expect(overlayLayer()).toBeUndefined();
    });

    it("follow the list as changes are accepted, and leave the saved blueprint alone", async () => {
      const view = await openChecked();
      const exported = structuredClone(ornate.export());
      act(() => view.result.current.updates.setTabOpen(true));
      await waitFor(() => expect(overlayLayer()).toBeDefined());
      const count = () => overlayLayer()?.find(".updates-review-box").length ?? 0;
      const before = count();

      await accept(view, ADDED_ID);

      await waitFor(() => expect(count()).toBe(before - 1));
      act(() => {
        ornate.history.undo();
      });
      expect(ornate.export()).toEqual(exported);
    });

    it("are removed when the user leaves the blueprint", async () => {
      const view = await openChecked();
      act(() => view.result.current.updates.setTabOpen(true));
      await waitFor(() => expect(overlayLayer()).toBeDefined());

      view.unmount();

      expect(overlayLayer()).toBeUndefined();
    });

    it("select a row and open the popover when a box is clicked", async () => {
      const view = await openChecked();
      act(() => view.result.current.updates.setTabOpen(true));
      await waitFor(() => expect(overlayLayer()).toBeDefined());
      const added = view.result.current.updates.sheets[0].newRows.find(
        (row) => row.row.kind === "added"
      );
      const rect = added?.row.after;
      expect(rect).toBeDefined();
      const clientX = (rect?.x ?? 0) + (rect?.width ?? 0) / 2;
      const clientY = (rect?.y ?? 0) + (rect?.height ?? 0) / 2;

      ornate.activeTool = ornate.tools.SELECT;
      act(() => {
        ornate.stage.setPointersPositions({ clientX, clientY });
        const evt = { button: 0, clientX, clientY, preventDefault: vi.fn() };
        ornate.stage.fire("mousedown", { evt });
        ornate.stage.fire("mouseup", { evt });
      });

      expect(view.result.current.updates.selectedRowId).toBe(added?.id);
      expect(view.result.current.updates.popover).toMatchObject({
        rowId: added?.id,
        x: clientX,
        y: clientY,
      });
      act(() => view.result.current.updates.closePopover());
      expect(view.result.current.updates.popover).toBeUndefined();
    });

    it("close the popover and selection when the tab closes", async () => {
      const view = await openChecked();
      act(() => view.result.current.updates.setTabOpen(true));
      act(() => view.result.current.updates.selectRow(ADDED_ID));

      act(() => view.result.current.updates.setTabOpen(false));

      expect(view.result.current.updates.selectedRowId).toBeUndefined();
    });

    it("close the popover and clear the selection when the selected change is declined", async () => {
      const view = await openChecked();
      act(() => view.result.current.updates.setTabOpen(true));
      await waitFor(() => expect(overlayLayer()).toBeDefined());
      const rect = view.result.current.updates.sheets[0].newRows.find((row) => row.id === ADDED_ID)
        ?.row.after;
      const clientX = (rect?.x ?? 0) + (rect?.width ?? 0) / 2;
      const clientY = (rect?.y ?? 0) + (rect?.height ?? 0) / 2;
      ornate.activeTool = ornate.tools.SELECT;
      act(() => {
        ornate.stage.setPointersPositions({ clientX, clientY });
        const evt = { button: 0, clientX, clientY, preventDefault: vi.fn() };
        ornate.stage.fire("mousedown", { evt });
        ornate.stage.fire("mouseup", { evt });
      });
      expect(view.result.current.updates.popover?.rowId).toBe(ADDED_ID);
      expect(view.result.current.updates.selectedRowId).toBe(ADDED_ID);

      act(() => view.result.current.updates.decline([ADDED_ID]));

      expect(view.result.current.updates.popover).toBeUndefined();
      expect(view.result.current.updates.selectedRowId).toBeUndefined();
      expect(view.result.current.updates.sheets[0].declinedRows.map((row) => row.id)).toEqual([
        ADDED_ID,
      ]);
    });

    it("keep the selection when another change is declined, and clear it when the selected one is accepted", async () => {
      const view = await openChecked();
      act(() => view.result.current.updates.setTabOpen(true));
      act(() => view.result.current.updates.selectRow(ADDED_ID));

      act(() => view.result.current.updates.decline([REMOVED_ID]));
      expect(view.result.current.updates.selectedRowId).toBe(ADDED_ID);

      await accept(view, ADDED_ID);
      expect(view.result.current.updates.selectedRowId).toBeUndefined();
    });

    it("move the view to a change or a sheet", async () => {
      const view = await openChecked();
      const zoomTo = vi.spyOn(ornate, "zoomTo").mockImplementation(() => {});
      const zoomToNode = vi.spyOn(ornate, "zoomToNode").mockImplementation(() => {});

      act(() => view.result.current.updates.focusRow(ADDED_ID));
      act(() => view.result.current.updates.focusSheet("sheet-a"));

      expect(zoomTo).toHaveBeenCalledTimes(1);
      expect(zoomToNode).toHaveBeenCalledWith(ornate.stage.findOne("#sheet-a"));
      expect(view.result.current.updates.selectedRowId).toBe(ADDED_ID);
    });
  });
  describe("a new document version", () => {
    const OLD_DOC = "drawing_Rev2.pdf";
    const NEW_DOC = "drawing_Rev10.pdf";
    const VERSION_ID = (key: string) => updateRowId("s", "file-version:version", key);

    /** A sheet on an old document whose newer version is in CDF, with one box the new one lacks. */
    const withNewVersion = async () => {
      ornate.destroy();
      document.body.innerHTML = "";
      ornate = createTestCanvas("use-blueprint-updates-version-host");
      const sheet = addTestSheet(ornate, { id: "s", file: OLD_DOC });
      sheet.setAttrs({
        sheetSourceVersion: "old",
        sheetCopyReference: { space: "saved", externalId: "original" },
      });
      hydrateTestBox(ornate, sheet, { edge: "obsolete" });
      ornate.history.rebase();
      ornate.registerFileUrlExplodeMerge({
        getURLFunc: vi.fn().mockResolvedValue(new ArrayBuffer(8)),
      });
      const api = {
        views: { retrieve: vi.fn().mockResolvedValue({ items: [sheetCopyView] }) },
        files: {
          retrieve: vi.fn(
            async ([{ instanceId, externalId }]: {
              instanceId?: { externalId: string };
              externalId?: string;
            }[]) => [
              {
                uploaded: true,
                uploadedTime: 1000,
                name: instanceId?.externalId ?? externalId ?? "",
              },
            ]
          ),
        },
        instances: {
          retrieve: vi.fn().mockResolvedValue({ items: [] }),
          upsert: vi.fn(),
          list: vi.fn().mockResolvedValue({ items: [{ externalId: NEW_DOC }] }),
        },
      };
      const reads = fakeCdfReads({ [NEW_DOC]: [{ edge: "added" }] });
      const sources = [
        createFileVersionSource(api as unknown as CogniteClient, reads.fetchAnnotations, vi.fn()),
        createAnnotationUpdateSource(reads),
      ];
      const view = renderUpdates({}, {}, sources);
      await waitFor(() => expect(view.result.current.updates.checked).toBe(true));
      return { ...view, sheet };
    };

    it("lists the version with the annotation changes compared against the new document", async () => {
      const { result, sheet } = await withNewVersion();

      const [row] = result.current.updates.sheets;
      expect(row.hasAfterView).toBe(true);
      expect(
        row.newRows.map((entry) => [entry.row.kind, entry.row.dependsOn !== undefined])
      ).toEqual([
        ["version", false],
        ["added", true],
        ["removed", true],
      ]);
      expect(sheet.attrs.fileReference.externalId).toBe(OLD_DOC);
      expect(result.current.updates.newCount).toBe(3);
    });

    it("accepting the version runs prepare and apply, as one undo step with its annotation changes", async () => {
      const view = await withNewVersion();
      const version = view.result.current.updates.sheets[0].newRows[0];

      await accept(view, version.id);

      expect(view.sheet.attrs.fileReference.externalId).toBe(NEW_DOC);
      expect(boxIdsOf(ornate, "s")).toEqual(["s-added-shape-s"]);
      expect(ornate.history.getState().undoDepth).toBe(1);
      expect(view.result.current.updates.sheets).toEqual([]);

      act(() => {
        ornate.history.undo();
      });
      await waitFor(() => expect(view.result.current.updates.newCount).toBe(3));
      expect(view.sheet.attrs.fileReference.externalId).toBe(OLD_DOC);
    });

    it("declining the version declines its annotation changes, and nothing is applied", async () => {
      const view = await withNewVersion();
      const [version] = view.result.current.updates.sheets[0].newRows;

      act(() => view.result.current.updates.decline([version.id]));

      expect(view.result.current.updates.sheets[0].declinedRows).toHaveLength(3);
      expect(view.result.current.updates.newCount).toBe(0);
      expect(view.sheet.attrs.fileReference.externalId).toBe(OLD_DOC);
      expect(ornate.history.getState().undoDepth).toBe(0);
      expect([...readDeclinedUpdates("test-project", BLUEPRINT_ID)]).toHaveLength(3);
      expect(VERSION_ID(version.row.key)).toBe(version.id);
    });

    it("goes back to Before once the version is accepted, so a later version starts at Before", async () => {
      const view = await withNewVersion();
      act(() => view.result.current.updates.setTabOpen(true));
      act(() => view.result.current.updates.setSheetView("s", "after"));
      await waitFor(() => expect(ornate.stage.find("#updates-review-after-s")).toHaveLength(1));
      const [version] = view.result.current.updates.sheets[0].newRows;

      await accept(view, version.id);

      await waitFor(() => expect(view.result.current.updates.sheetViews).toEqual({}));
      await waitFor(() => expect(ornate.stage.find("#updates-review-after-s")).toHaveLength(0));
      act(() => {
        ornate.history.undo();
      });
      await waitFor(() => expect(view.result.current.updates.newCount).toBe(3));
      expect(view.result.current.updates.sheetViews).toEqual({});
      expect(ornate.stage.find("#updates-review-after-s")).toHaveLength(0);
    });

    it("keeps the After page over its sheet when the sheet is moved", async () => {
      const view = await withNewVersion();
      const page = () => ornate.stage.find("#updates-review-after-s")[0];
      act(() => view.result.current.updates.setTabOpen(true));
      act(() => view.result.current.updates.setSheetView("s", "after"));
      await waitFor(() => expect(page()).toBeDefined());

      act(() => {
        view.sheet.x(640);
        view.sheet.y(320);
        view.sheet.scaleX(2);
      });

      expect(page().x()).toBe(640);
      expect(page().y()).toBe(320);
      expect(page().scaleX()).toBe(2);

      act(() => view.result.current.updates.setSheetView("s", "before"));
      await waitFor(() => expect(page()).toBeUndefined());
      act(() => {
        view.sheet.x(10);
      });
      expect(page()).toBeUndefined();
    });

    it("swaps the page in place for Before / After, only while the tab is open", async () => {
      const view = await withNewVersion();
      const page = () => ornate.stage.find("#updates-review-after-s");

      act(() => view.result.current.updates.setSheetView("s", "after"));
      expect(page()).toHaveLength(0);
      act(() => view.result.current.updates.setTabOpen(true));
      await waitFor(() => expect(page()).toHaveLength(1));
      expect(page()[0].getAttr("fileReference")?.externalId).toBe(NEW_DOC);
      expect(ornate.export().some((shape) => shape.attrs?.id === "updates-review-after-s")).toBe(
        false
      );

      act(() => view.result.current.updates.setSheetView("s", "before"));
      await waitFor(() => expect(page()).toHaveLength(0));

      act(() => view.result.current.updates.setSheetView("s", "after"));
      await waitFor(() => expect(page()).toHaveLength(1));
      act(() => view.result.current.updates.setTabOpen(false));
      expect(page()).toHaveLength(0);
      expect(view.result.current.updates.sheetViews).toEqual({});
    });
  });
});

describe("useBlueprintUpdates: comment context backfill", () => {
  const backfill = vi.fn().mockResolvedValue(undefined);
  const blueprint = makeBlueprintDefinition({ externalId: "bp-backfill" });
  const render = (props: Partial<UseBlueprintUpdatesOptions> & { blueprintId?: string }) =>
    renderHookWithProviders(
      (p: typeof props) =>
        useBlueprintUpdates({
          blueprintId: "bp-backfill",
          canEdit: true,
          ready: true,
          ornate: undefined,
          blueprintRef: { current: blueprint },
          shapeRuleGroupsRef: { current: undefined },
          showToast: vi.fn(),
          hideToast: vi.fn(),
          sources: [],
          ...p,
        }),
      {
        initialProps: props,
        blueprintService: { backfillCommentContext: backfill } as never,
      }
    );

  beforeEach(() => backfill.mockClear());

  it("runs once for an editor on a ready blueprint, not again on re-render", async () => {
    const view = render({ blueprintId: "bp-once" });
    await waitFor(() => expect(backfill).toHaveBeenCalledTimes(1));
    expect(backfill).toHaveBeenCalledWith("bp-once", blueprint);
    view.rerender({ blueprintId: "bp-once" });
    await act(async () => {});
    expect(backfill).toHaveBeenCalledTimes(1);
  });

  it("does not run for a viewer or before the blueprint is ready", async () => {
    render({ blueprintId: "bp-viewer", canEdit: false });
    render({ blueprintId: "bp-notready", ready: false });
    await act(async () => {});
    expect(backfill).not.toHaveBeenCalled();
  });

  it("swallows a failure", async () => {
    backfill.mockRejectedValueOnce(new Error("boom"));
    render({ blueprintId: "bp-fail" });
    await waitFor(() => expect(backfill).toHaveBeenCalledTimes(1));
  });
});
