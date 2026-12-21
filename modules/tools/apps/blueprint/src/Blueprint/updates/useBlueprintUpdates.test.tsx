import type { BlueprintDefinition } from "@/Blueprint/typings";
import type { CogniteOrnate } from "@/ornate/ornate";
import { makeBlueprintDefinition, makeRuleGroup } from "@/test-utils/factories";
import { renderHookWithProviders } from "@/test-utils/renderWithProviders";
import { act, waitFor } from "@testing-library/react";
import type { MutableRefObject } from "react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { createAnnotationUpdateSource } from "./annotation-source";
import {
  type TestAnnotation,
  addTestSheet,
  boxIdsOf,
  createTestCanvas,
  fakeCdfReads,
  hydrateTestBox,
} from "./test-fixtures";
import { type UseBlueprintUpdatesOptions, useBlueprintUpdates } from "./useBlueprintUpdates";

const FILE = "068-195-0406_Rev5.pdf";
const CHANGED: TestAnnotation[] = [{ edge: "kept" }, { edge: "new", x: 0.2, y: 0.6 }];

describe("useBlueprintUpdates", () => {
  let ornate: CogniteOrnate;
  let blueprintRef: MutableRefObject<BlueprintDefinition | undefined>;
  let showToast: ReturnType<
    typeof vi.fn<(toast: Parameters<UseBlueprintUpdatesOptions["showToast"]>[0]) => string>
  >;

  beforeEach(() => {
    sessionStorage.clear();
    localStorage.clear();
    ornate = createTestCanvas("use-blueprint-updates-host");
    const sheet = addTestSheet(ornate, { id: "sheet-a", file: FILE });
    hydrateTestBox(ornate, sheet, { edge: "kept" });
    hydrateTestBox(ornate, sheet, { edge: "gone", x: 0.7 });
    ornate.history.rebase();
    blueprintRef = {
      current: makeBlueprintDefinition({
        externalId: "bp-updates",
        ruleGroups: [makeRuleGroup({ id: "g-all" })],
        shapeRuleGroups: {},
      }),
    };
    showToast = vi.fn(() => "toast-1");
  });

  afterEach(() => {
    ornate.destroy();
    document.body.innerHTML = "";
  });

  it("checks for updates and applies accepted changes", async () => {
    const source = createAnnotationUpdateSource(fakeCdfReads({ [FILE]: CHANGED }));
    const { result } = renderHookWithProviders(() =>
      useBlueprintUpdates({
        blueprintId: "bp-updates",
        ornate,
        blueprintRef,
        shapeRuleGroupsRef: { current: {} },
        sources: [source],
        canEdit: true,
        ready: true,
        showToast,
        hideToast: vi.fn(),
      })
    );

    await act(async () => {
      await result.current.refresh();
    });
    await waitFor(() => expect(result.current.sheets).toHaveLength(1));

    await act(async () => {
      await result.current.acceptAll();
    });
    expect(boxIdsOf(ornate, "sheet-a")).toEqual([
      "sheet-a-kept-shape-sheet-a",
      "sheet-a-new-shape-sheet-a",
    ]);
  });
});
