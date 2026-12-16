/**
 * REGRESSION: text in a pinned card could not be copied.
 *
 * The blueprint's capture-phase keydown handler copied the selected shapes (and cancelled the
 * browser's copy) even when the key came from a card, and Cmd/Ctrl+A always selected all shapes.
 *
 * LOCK: keys from inside a card (or while card text is selected) leave copy, cut, paste and
 * select-all to the browser; Cmd/Ctrl+A there selects that card's text. On the blueprint itself
 * the shortcuts are unchanged.
 */

import { RelationCard } from "@/Blueprint/components/RelationCard";
import { useCanvasShortcuts } from "@/Blueprint/hooks/useCanvasShortcuts";
import { useCardFieldPreferences } from "@/Blueprint/hooks/useCardFieldPreferences";
import { clearClipboard, hasClipboardContent } from "@/ornate/actions/clipboard";
import { CogniteOrnate } from "@/ornate/ornate";
import { Rect } from "@/ornate/shapes";
import { isMacPlatform } from "@/ornate/shortcuts/registry";
import { mountOrnateContainer } from "@/test-utils/konva-mock";
import { renderWithProviders, screen } from "@/test-utils/renderWithProviders";
import { renderHook } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

// Card field choices are per-user storage; fix them so the card shows these fields.
vi.mock("@/Blueprint/hooks/useCardFieldPreferences", () => ({
  useCardFieldPreferences: vi.fn(() => ({
    visibleFields: ["externalId", "name"],
    toggleField: vi.fn(),
    showPicker: false,
    setShowPicker: vi.fn(),
  })),
}));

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

describe("copying text from a card", () => {
  let ornate: CogniteOrnate;

  beforeEach(() => {
    vi.mocked(useCardFieldPreferences).mockClear();
    clearClipboard();
    mountOrnateContainer("card-copy-host");
    ornate = new CogniteOrnate({ container: "#card-copy-host" });
    ornate.addShape([new Rect({ id: "a", x: 0, y: 0, width: 50, height: 50 })]);
    ornate.transformer.setSelectedNodes([ornate.getNodeById("a")] as never);
    renderHook(() =>
      useCanvasShortcuts({
        ornateViewerRef: { current: ornate },
        isReady: true,
        canDelete: true,
        deleteShapes: vi.fn(),
      })
    );
    renderWithProviders(
      <RelationCard
        viewName="WorkOrder"
        assetName="SITE_A.L4.CO.CDN7L964"
        instances={[
          { externalId: "wo-1", space: "s", version: 1, properties: { name: "Work order A" } },
        ]}
      />
    );
  });

  afterEach(() => {
    window.getSelection()?.removeAllRanges();
    ornate.destroy();
  });

  it("Cmd/Ctrl+C on card text is left to the browser while shapes are selected", () => {
    const title = screen.getByText("SITE_A.L4.CO.CDN7L964");
    window.getSelection()?.selectAllChildren(title);

    expect(key("c", title).defaultPrevented).toBe(false);
    expect(hasClipboardContent()).toBe(false);
  });

  it("Cmd/Ctrl+A in a card selects the card's text, not the shapes", () => {
    const cell = screen.getByText("Work order A");

    expect(key("a", cell).defaultPrevented).toBe(true);

    expect(ornate.transformer.nodes().map((n) => n.id())).toEqual(["a"]);
    expect(window.getSelection()?.toString()).toContain("SITE_A.L4.CO.CDN7L964");
  });

  it("copy on the blueprint still copies the selected shapes", () => {
    expect(key("c", document.body).defaultPrevented).toBe(true);
    expect(hasClipboardContent()).toBe(true);
  });
});
