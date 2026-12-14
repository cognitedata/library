/**
 * REGRESSION: what the user answers in the Updates tab must hold.
 *
 * - Accepting one added annotation applies only that one, in one undo step, and its row goes away.
 * - A declined change stays listed under Declined after the blueprint is opened again, without
 *   counting as new; accepting it later applies it and removes the row.
 * - Undoing an accept brings the row back in the section it came from.
 */
import type { BlueprintDefinition } from "@/Blueprint/typings";
import { createAnnotationUpdateSource } from "@/Blueprint/updates/annotation-source";
import { updateRowId } from "@/Blueprint/updates/blueprint-updates";
import {
  type TestAnnotation,
  addTestSheet,
  boxIdsOf,
  createTestCanvas,
  fakeCdfReads,
  hydrateTestBox,
} from "@/Blueprint/updates/test-fixtures";
import { readDeclinedUpdates } from "@/Blueprint/updates/update-notice-storage";
import { useBlueprintUpdates } from "@/Blueprint/updates/useBlueprintUpdates";
import { HISTORY_LABELS } from "@/ornate/history/labels";
import type { CogniteOrnate } from "@/ornate/ornate";
import { makeBlueprintDefinition } from "@/test-utils/factories";
import { renderHookWithProviders } from "@/test-utils/renderWithProviders";
import { act, waitFor } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

const FILE = "068-195-0406_Rev5.pdf";
const BLUEPRINT_ID = "bp-updates-decisions";

/** CDF has two annotations the sheet lacks, and no longer has one of its boxes. */
const CDF: TestAnnotation[] = [
  { edge: "kept" },
  { edge: "first", x: 0.2, y: 0.6 },
  { edge: "second", x: 0.6, y: 0.6 },
];
const FIRST = updateRowId("sheet-a", "annotations:added", "first:asset-first");
const SECOND = updateRowId("sheet-a", "annotations:added", "second:asset-second");
const BOXES_BEFORE = ["sheet-a-gone-shape-sheet-a", "sheet-a-kept-shape-sheet-a"];

describe("the Updates tab's decisions", () => {
  let ornate: CogniteOrnate;
  const blueprintRef: { current: BlueprintDefinition | undefined } = { current: undefined };
  const shapeRuleGroupsRef: { current: BlueprintDefinition["shapeRuleGroups"] } = {
    current: undefined,
  };

  beforeEach(() => {
    localStorage.clear();
    sessionStorage.clear();
    ornate = createTestCanvas("updates-decisions-host");
    const sheet = addTestSheet(ornate, { id: "sheet-a", file: FILE });
    hydrateTestBox(ornate, sheet, { edge: "kept" });
    hydrateTestBox(ornate, sheet, { edge: "gone", x: 0.7 });
    ornate.history.rebase();
    blueprintRef.current = makeBlueprintDefinition({ externalId: BLUEPRINT_ID });
    shapeRuleGroupsRef.current = blueprintRef.current.shapeRuleGroups;
  });

  afterEach(() => {
    ornate.destroy();
    document.body.innerHTML = "";
  });

  /** Opens the blueprint: the hook checks CDF once it is ready. */
  const open = async () => {
    const source = createAnnotationUpdateSource(fakeCdfReads({ [FILE]: CDF }));
    const view = renderHookWithProviders(() =>
      useBlueprintUpdates({
        blueprintId: BLUEPRINT_ID,
        canEdit: true,
        ready: true,
        ornate,
        blueprintRef,
        shapeRuleGroupsRef,
        showToast: vi.fn(() => "toast"),
        hideToast: vi.fn(),
        sources: [source],
      })
    );
    await waitFor(() => expect(view.result.current.checked).toBe(true));
    return view;
  };

  const sections = (updates: { sheets: { newRows: unknown[]; declinedRows: unknown[] }[] }) => ({
    new: updates.sheets.flatMap((sheet) => sheet.newRows).length,
    declined: updates.sheets.flatMap((sheet) => sheet.declinedRows).length,
  });
  const rowKeys = (rows: { row: { key: string } }[]) => rows.map((row) => row.row.key).sort();

  it("applies only the accepted annotation, as one undo step, and its row disappears", async () => {
    const { result } = await open();
    expect(result.current.newCount).toBe(3);

    await act(async () => result.current.accept([FIRST]));

    expect(boxIdsOf(ornate, "sheet-a")).toEqual(
      [...BOXES_BEFORE, "sheet-a-first-shape-sheet-a"].sort()
    );
    expect(ornate.history.getState()).toMatchObject({
      undoDepth: 1,
      undoLabel: HISTORY_LABELS.updateAnnotations,
    });
    await waitFor(() => expect(result.current.newCount).toBe(2));
    const [sheet] = result.current.sheets;
    expect(rowKeys(sheet.newRows)).toEqual(
      ["second:asset-second", "sheet-a-gone-shape-sheet-a"].sort()
    );
    expect(sheet.declinedRows).toEqual([]);

    // One undo takes back exactly that step.
    act(() => {
      ornate.history.undo();
    });
    expect(boxIdsOf(ornate, "sheet-a")).toEqual(BOXES_BEFORE);
    expect(ornate.history.getState().undoDepth).toBe(0);
  });

  it("keeps a declined change listed under Declined, without a count, after reopening; accepting it later removes it", async () => {
    const first = await open();
    act(() => first.result.current.decline([SECOND]));
    expect(sections(first.result.current)).toEqual({ new: 2, declined: 1 });
    expect(first.result.current.newCount).toBe(2);
    expect(boxIdsOf(ornate, "sheet-a")).toEqual(BOXES_BEFORE);
    first.unmount();
    expect([...readDeclinedUpdates("test-project", BLUEPRINT_ID)]).toEqual([SECOND]);

    // Opened again: the same check, and the declined change is still there, answered.
    const reopened = await open();
    const [sheet] = reopened.result.current.sheets;
    expect(rowKeys(sheet.declinedRows)).toEqual(["second:asset-second"]);
    expect(rowKeys(sheet.newRows)).toEqual(
      ["first:asset-first", "sheet-a-gone-shape-sheet-a"].sort()
    );
    expect(reopened.result.current.newCount).toBe(2);

    await act(async () => reopened.result.current.accept([SECOND]));

    expect(boxIdsOf(ornate, "sheet-a")).toContain("sheet-a-second-shape-sheet-a");
    expect(ornate.history.getState().undoDepth).toBe(1);
    await waitFor(() => expect(reopened.result.current.sheets[0].declinedRows).toEqual([]));
    expect(rowKeys(reopened.result.current.sheets[0].newRows)).toEqual(
      ["first:asset-first", "sheet-a-gone-shape-sheet-a"].sort()
    );
  });

  it("brings the row back, in the section it came from, when an accept is undone", async () => {
    const { result } = await open();
    act(() => result.current.decline([SECOND]));

    // A new change, accepted and undone: back in New.
    await act(async () => result.current.accept([FIRST]));
    await waitFor(() => expect(result.current.newCount).toBe(1));
    act(() => {
      ornate.history.undo();
    });
    await waitFor(() => expect(result.current.newCount).toBe(2));
    expect(rowKeys(result.current.sheets[0].newRows)).toContain("first:asset-first");
    expect(rowKeys(result.current.sheets[0].declinedRows)).toEqual(["second:asset-second"]);

    // A declined change, accepted and undone: back in Declined, still without a count.
    await act(async () => result.current.accept([SECOND]));
    await waitFor(() => expect(result.current.sheets[0].declinedRows).toEqual([]));
    act(() => {
      ornate.history.undo();
    });
    await waitFor(() =>
      expect(rowKeys(result.current.sheets[0].declinedRows)).toEqual(["second:asset-second"])
    );
    expect(result.current.newCount).toBe(2);
    expect(rowKeys(result.current.sheets[0].newRows)).not.toContain("second:asset-second");

    // And redo applies it again, once more removing the row.
    act(() => {
      ornate.history.redo();
    });
    await waitFor(() => expect(result.current.sheets[0].declinedRows).toEqual([]));
    expect(result.current.newCount).toBe(2);
  });
});
