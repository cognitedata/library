/**
 * REGRESSION: Updates tab bugs that were only visible with more than one thing going on.
 *
 * - A Refresh that reads a sheet badly must not forget what was declined on it.
 * - The open-tab request counter must keep counting on a second blueprint, or its first request is
 *   mistaken for the stale one the tab started with.
 * - A Refresh while a change is being accepted must not swap the prepared changes for unprepared
 *   ones (a version would be applied without its sheet copy).
 * - Changes the history doesn't step (a system save, a sheet added later) still update the list.
 */
import { updatesTabRequestAtom } from "@/Blueprint/Sidebar/state";
import type { BlueprintDefinition } from "@/Blueprint/typings";
import type { CogniteOrnate } from "@/ornate/ornate";
import { makeBlueprintDefinition } from "@/test-utils/factories";
import { renderHookWithProviders } from "@/test-utils/renderWithProviders";
import { act, waitFor } from "@testing-library/react";
import type { MutableRefObject } from "react";
import { useRecoilValue } from "recoil";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { createAnnotationUpdateSource } from "@/Blueprint/updates/annotation-source";
import { updateRowId } from "@/Blueprint/updates/blueprint-updates";
import {
  type TestAnnotation,
  addTestSheet,
  createTestCanvas,
  fakeCdfReads,
  hydrateTestBox,
} from "@/Blueprint/updates/test-fixtures";
import type { BlueprintUpdateSource, ShapeRuleGroups } from "@/Blueprint/updates/types";
import { readDeclinedUpdates } from "@/Blueprint/updates/update-notice-storage";
import { useBlueprintUpdates } from "@/Blueprint/updates/useBlueprintUpdates";

const FILE = "regression-a.pdf";
const OTHER = "regression-b.pdf";
const BLUEPRINT_ID = "bp-updates-regression";
const CDF: TestAnnotation[] = [{ edge: "kept" }, { edge: "new", x: 0.2, y: 0.6 }];
const ADDED = updateRowId("sheet-a", "annotations:added", "new:asset-new");

describe("Updates tab", () => {
  let ornate: CogniteOrnate;
  let blueprintRef: MutableRefObject<BlueprintDefinition | undefined>;
  let shapeRuleGroupsRef: MutableRefObject<ShapeRuleGroups | undefined>;

  beforeEach(() => {
    localStorage.clear();
    sessionStorage.clear();
    ornate = createTestCanvas("updates-regression-host");
    const sheet = addTestSheet(ornate, { id: "sheet-a", file: FILE });
    hydrateTestBox(ornate, sheet, { edge: "kept" });
    ornate.history.rebase();
    blueprintRef = { current: makeBlueprintDefinition({ externalId: BLUEPRINT_ID }) };
    shapeRuleGroupsRef = { current: {} };
  });

  afterEach(() => {
    ornate.destroy();
    document.body.innerHTML = "";
  });

  const open = async (
    annotations: Record<string, TestAnnotation[]> = { [FILE]: CDF },
    sources?: BlueprintUpdateSource[]
  ) => {
    const reads = fakeCdfReads(annotations);
    const resolvedSources = sources ?? [createAnnotationUpdateSource(reads)];
    const view = renderHookWithProviders(() => ({
      updates: useBlueprintUpdates({
        blueprintId: BLUEPRINT_ID,
        canEdit: true,
        ready: true,
        ornate,
        blueprintRef,
        shapeRuleGroupsRef,
        showToast: vi.fn(() => "toast"),
        hideToast: vi.fn(),
        sources: resolvedSources,
      }),
      request: useRecoilValue(updatesTabRequestAtom),
    }));
    await waitFor(() => expect(view.result.current.updates.checked).toBe(true));
    return { ...view, reads };
  };

  it("keeps what was declined on a sheet when a Refresh couldn't read it", async () => {
    const view = await open();
    act(() => view.result.current.updates.decline([ADDED]));
    view.reads.fetchAnnotations.mockRejectedValue(new Error("offline"));

    await act(async () => view.result.current.updates.refresh());

    expect([...readDeclinedUpdates("test-project", BLUEPRINT_ID)]).toEqual([ADDED]);
  });

  it("numbers the open-tab requests on from one blueprint to the next", async () => {
    const first = await open();
    act(() => first.result.current.updates.review());
    const firstNonce = first.result.current.request?.nonce ?? 0;
    first.unmount();

    const second = await open();
    act(() => second.result.current.updates.review());

    expect(second.result.current.request?.nonce).toBeGreaterThan(firstNonce);
  });

  it("applies the changes that were prepared when a Refresh finishes during an accept", async () => {
    const made: { prepared: boolean; apply: ReturnType<typeof vi.fn> }[] = [];
    let finish: (() => void) | undefined;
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
                  if (index === 0) finish = done;
                  else done();
                }),
              apply: state.apply,
            },
          ],
          errors: [],
        };
      },
    };
    const view = await open({}, [source]);
    let accepting: Promise<void> = Promise.resolve();
    act(() => {
      accepting = view.result.current.updates.accept([updateRowId("sheet-a", "test:g", "k")]);
    });
    await waitFor(() => expect(finish).toBeDefined());
    await act(async () => view.result.current.updates.refresh());

    await act(async () => {
      finish?.();
      await accepting;
    });

    expect(made[0].apply).toHaveBeenCalledTimes(1);
    expect(made[1].apply).not.toHaveBeenCalled();
  });

  it("updates the list after a save that is no history step, and checks a sheet added later", async () => {
    hydrateTestBox(ornate, ornate.stage.findOne("#sheet-a") as never, { edge: "gone", x: 0.7 });
    ornate.history.rebase();
    const view = await open({ [FILE]: CDF, [OTHER]: [{ edge: "b-new" }] });
    expect(view.result.current.updates.newCount).toBe(2);

    ornate.stage.findOne("#sheet-a-gone-shape-sheet-a")?.destroy();
    ornate.emitSaveEvent();
    await waitFor(() => expect(view.result.current.updates.newCount).toBe(1));
    expect(view.reads.fetchAnnotations).toHaveBeenCalledTimes(1);

    addTestSheet(ornate, { id: "sheet-b", file: OTHER, x: 1200 });
    ornate.emitSaveEvent();

    await waitFor(() => expect(view.result.current.updates.newCount).toBe(2));
    expect(view.reads.fetchAnnotations).toHaveBeenCalledTimes(2);
  });
});
