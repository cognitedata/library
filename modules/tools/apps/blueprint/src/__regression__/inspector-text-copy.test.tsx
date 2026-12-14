/**
 * REGRESSION: the file name (and other text) in the Inspector could not be copied.
 *
 * The blueprint's capture-phase keydown handler copied the selected shapes (and cancelled the
 * browser's copy) even when the key came from the Inspector side panel, and Cmd/Ctrl+A always
 * selected every shape.
 *
 * Clicking a button in the Inspector must not hand Cmd/Ctrl+A to the browser either (it then
 * highlighted the panel's text and Backspace deleted only one shape).
 *
 * LOCK: the Inspector's text belongs to the browser only while the user has selected some of it.
 * Without a text selection its keys act on the blueprint's shapes like any other key.
 */

import { Inspector } from "@/Blueprint/Inspector/Inspector";
import { useCanvasShortcuts } from "@/Blueprint/hooks/useCanvasShortcuts";
import {
  BlueprintContext,
  blueprintContextDefaultValue,
} from "@/Blueprint/providers/BlueprintContextProvider";
import type { ServiceContextType } from "@/Blueprint/providers/ServiceProvider";
import { activeBlueprintAtom } from "@/Blueprint/state";
import { clearClipboard, hasClipboardContent } from "@/ornate/actions/clipboard";
import { CogniteOrnate } from "@/ornate/ornate";
import { Rect } from "@/ornate/shapes";
import type { OrnateShapeConfig } from "@/ornate/shapes";
import { isMacPlatform } from "@/ornate/shortcuts/registry";
import { selectedShapesAtom } from "@/ornate/state";
import { mountOrnateContainer } from "@/test-utils/konva-mock";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { renderWithProviders, screen } from "@/test-utils/renderWithProviders";
import { renderHook } from "@testing-library/react";
import type { Node } from "konva/lib/Node";
import { RecoilRoot } from "recoil";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

// Card data hooks and CDF reads, stubbed so the Inspector renders without CDF.
vi.mock("@/Blueprint/hooks/useCardFieldPreferences", () => ({
  useCardFieldPreferences: () => ({
    visibleFields: ["name"],
    toggleField: vi.fn(),
    showPicker: false,
    setShowPicker: vi.fn(),
  }),
}));

vi.mock("@/Blueprint/hooks/useQuery/useViewPropertiesQuery", () => ({
  useViewPropertiesQuery: () => ({
    data: [{ identifier: "name", dmDisplayName: "Name" }],
    isLoading: false,
  }),
}));

vi.mock("@/Blueprint/utils/getShapeFileOverlap", () => ({
  getShapeFileOverlap: () => null,
}));

vi.mock("@/utils/cdf/cdm-helpers", async (importOriginal) => {
  const actual = await importOriginal<typeof import("@/utils/cdf/cdm-helpers")>();
  return {
    ...actual,
    retrieveFile: vi.fn().mockResolvedValue({
      externalId: "file-1",
      space: "cdf_cdm",
      name: "PS7_SFD_0001.pdf",
    }),
  };
});

const key = (k: string, target: EventTarget) => {
  const e = new KeyboardEvent("keydown", {
    key: k,
    bubbles: true,
    cancelable: true,
    ...(isMacPlatform() ? { metaKey: true } : { ctrlKey: true }),
  });
  target.dispatchEvent(e);
  return e;
};

describe("copying text from the Inspector", () => {
  let ornate: CogniteOrnate;
  const deleteShapes = vi.fn();

  beforeEach(() => {
    clearClipboard();
    mountOrnateContainer("inspector-copy-host");
    ornate = new CogniteOrnate({ container: "#inspector-copy-host" });
    deleteShapes.mockClear();
    ornate.addShape([
      new Rect({ id: "a", x: 0, y: 0, width: 50, height: 50 }),
      new Rect({ id: "b", x: 100, y: 0, width: 50, height: 50 }),
      new Rect({ id: "c", x: 200, y: 0, width: 50, height: 50 }),
    ]);
    ornate.transformer.setSelectedNodes([ornate.getNodeById("a") as Node<OrnateShapeConfig>]);
    renderHook(() =>
      useCanvasShortcuts({
        ornateViewerRef: { current: ornate },
        isReady: true,
        canDelete: true,
        deleteShapes,
      })
    );
    const sheet = new Rect({
      id: "sheet",
      x: 0,
      y: 0,
      width: 50,
      height: 50,
    });
    ornate.addShape([sheet]);
    const sheetNode = ornate.getNodeById("sheet");
    sheetNode?.setAttrs({
      type: "FILE_URL",
      fileReference: { externalId: "file-1", space: "cdf_cdm" },
    });
    renderWithProviders(
      <RecoilRoot
        initializeState={({ set }) => {
          set(selectedShapesAtom, sheetNode ? [sheetNode] : []);
          set(activeBlueprintAtom, {
            externalId: "bp-1",
            name: "BP",
            createdBy: { role: "editor" },
            lastOpened: Date.now(),
            nonPDFFiles: [],
            ornateShapes: [],
            timeSeriesTags: [],
            ruleGroups: [],
            shapeRuleGroups: {},
          });
        }}
      >
        <BlueprintContext.Provider
          value={{ ...blueprintContextDefaultValue, ornateViewer: { current: ornate } }}
        >
          <Inspector onShapeClicked={vi.fn()} />
        </BlueprintContext.Provider>
      </RecoilRoot>,
      {
        mockClient: createMockCogniteClient({ project: "p" }),
        user: { email: "editor@test.com", role: "editor" },
        blueprintService: {
          getAccessRights: () => "WRITE",
        } as unknown as ServiceContextType["blueprintService"],
      }
    );
  });

  afterEach(() => {
    window.getSelection()?.removeAllRanges();
    ornate.destroy();
  });

  it("Cmd/Ctrl+C on the file name is left to the browser while shapes are selected", async () => {
    const name = await screen.findByText("PS7_SFD_0001.pdf");
    window.getSelection()?.selectAllChildren(name);

    expect(key("c", name).defaultPrevented).toBe(false);
    expect(hasClipboardContent()).toBe(false);
  });

  it("Cmd/Ctrl+A with text selected in the Inspector selects that panel's text, not the shapes", async () => {
    const name = await screen.findByText("PS7_SFD_0001.pdf");
    window.getSelection()?.selectAllChildren(name);
    const selectedBefore = ornate.transformer.nodes().map((n) => n.id());

    key("a", name);

    expect(ornate.transformer.nodes().map((n) => n.id())).toEqual(selectedBefore);
    expect(window.getSelection()?.toString()).toContain("PS7_SFD_0001.pdf");
  });

  it("after clicking an Inspector button, Cmd/Ctrl+A and Backspace delete every shape", async () => {
    await screen.findByText("PS7_SFD_0001.pdf");
    const button = screen
      .getAllByRole("button")
      .find((candidate) => candidate.textContent !== "Back to navigation") as HTMLElement;
    button.focus();
    window.getSelection()?.removeAllRanges();

    expect(key("a", button).defaultPrevented).toBe(true);
    expect(
      ornate.transformer
        .nodes()
        .map((n) => n.id())
        .sort()
    ).toEqual(expect.arrayContaining(["a", "b", "c"]));

    const backspace = new KeyboardEvent("keydown", { key: "Backspace", bubbles: true });
    button.dispatchEvent(backspace);
    const deleted = deleteShapes.mock.calls[0][0].map((n: { id(): string }) => n.id());
    expect(deleted).toEqual(expect.arrayContaining(["a", "b", "c"]));
  });

  it("Cmd/Ctrl+C with no text selected copies the shapes even from the Inspector", async () => {
    const name = await screen.findByText("PS7_SFD_0001.pdf");
    window.getSelection()?.removeAllRanges();

    expect(key("c", name).defaultPrevented).toBe(true);
    expect(hasClipboardContent()).toBe(true);
  });

  it("copy on the blueprint still copies the selected shapes", () => {
    expect(key("c", document.body).defaultPrevented).toBe(true);
    expect(hasClipboardContent()).toBe(true);
  });
});
