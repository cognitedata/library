import { fireEvent, render, screen } from "@testing-library/react";
import Konva from "konva";
import { describe, expect, it, vi } from "vitest";

import { suppressedIdsForSplitPages } from "@/Blueprint/utils/annotation-canvas";

import { DocumentControl } from "./react/components/context-menu/controls/document-control";
import { isSplitPage, savedDocumentAttrs } from "./split-pages";

const doc = (attrs: Record<string, unknown>) =>
  new Konva.Group({ type: "FILE_URL", PDFMaxPages: 6, PDFCurrentPage: 1, ...attrs });

const renderControl = (node: Konva.Node) =>
  render(
    <DocumentControl
      nodes={[node as never]}
      instance={{ readOnly: false, history: { refreshMeta: vi.fn() } } as never}
    />
  );

describe("split pages", () => {
  it("recognises new and older split pages, but not whole documents", () => {
    expect(isSplitPage(doc({ splitPage: true, pageNumber: 2 }))).toBe(true);
    // Every loaded document has a page number, so that alone is not a split page.
    expect(isSplitPage(doc({ pageNumber: 1 }))).toBe(false);
    expect(isSplitPage(new Konva.Rect({ pageNumber: 1 }))).toBe(false);

    // Saved by a split before `splitPage` existed: the same file on several pages.
    const file = { space: "s", externalId: "ps7.pdf" };
    const layer = new Konva.Layer();
    const page1 = doc({ fileReference: file, pageNumber: 1 });
    const page2 = doc({ fileReference: file, pageNumber: 2 });
    layer.add(page1, page2);
    expect(isSplitPage(page1)).toBe(true);
    expect(isSplitPage(page2)).toBe(true);

    // The same file added twice, both whole: not split.
    const other = new Konva.Layer();
    const copyA = doc({ fileReference: file, pageNumber: 1 });
    const copyB = doc({ fileReference: file, pageNumber: 1 });
    other.add(copyA, copyB);
    expect(isSplitPage(copyA)).toBe(false);
  });

  it("drops runtime hooks from the attrs a page is built from", () => {
    const zoom = vi.fn();
    const attrs = savedDocumentAttrs({
      id: "doc-1",
      fileName: "a.pdf",
      onLoadListeners: [zoom],
      onErrorListeners: [vi.fn()],
      getURLFunc: vi.fn(),
      suppressedDiagramAnnotationIds: ["x"],
    });
    expect(attrs).toEqual({
      id: "doc-1",
      fileName: "a.pdf",
      suppressedDiagramAnnotationIds: ["x"],
    });
  });

  it("offers Split on a whole document only", () => {
    const { unmount } = renderControl(doc({}));
    expect(screen.getByRole("button", { name: "Split into pages" })).toBeTruthy();
    unmount();

    renderControl(doc({ splitPage: true, pageNumber: 2, PDFCurrentPage: 2 }));
    expect(screen.queryByRole("button", { name: "Split into pages" })).toBeNull();
    expect(screen.getByText("2 / 6")).toBeTruthy();
  });

  it("disables split button and guards explode when instance is readOnly or locked", () => {
    const addShape = vi.fn();
    const d = doc({});
    const { unmount } = render(
      <DocumentControl
        nodes={[d as never]}
        instance={{ readOnly: true, addShape, history: { refreshMeta: vi.fn() } } as never}
      />
    );
    const btn = screen.getByRole("button", { name: "Split into pages" });
    expect(btn).toBeDisabled();
    fireEvent.click(btn);
    expect(addShape).not.toHaveBeenCalled();
    unmount();

    // Locked document
    const dLocked = doc({ locked: true });
    render(
      <DocumentControl
        nodes={[dLocked as never]}
        instance={{ readOnly: false, addShape, history: { refreshMeta: vi.fn() } } as never}
      />
    );
    const btnLocked = screen.getByRole("button", { name: "Split into pages" });
    expect(btnLocked).toBeDisabled();
    fireEvent.click(btnLocked);
    expect(addShape).not.toHaveBeenCalled();
  });

  it("keeps deleted annotations deleted on the pages", () => {
    expect(
      suppressedIdsForSplitPages(
        { suppressedDiagramAnnotationIds: ["doc-1-edge-1", "edge-2", "edge-2"] },
        "doc-1"
      )
    ).toEqual(["edge-1", "edge-2"]);
  });
});
