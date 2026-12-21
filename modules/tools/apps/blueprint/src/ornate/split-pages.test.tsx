import { render, screen } from "@testing-library/react";
import Konva from "konva";
import { describe, expect, it, vi } from "vitest";
import { DocumentControl } from "./react/components/context-menu/controls/document-control";
import { isSplitPage, savedDocumentAttrs } from "./split-pages";

const doc = (attrs: Record<string, unknown>) =>
  new Konva.Group({ type: "FILE_URL", PDFMaxPages: 6, PDFCurrentPage: 1, ...attrs });

describe("split pages", () => {
  it("recognises split pages but not whole documents", () => {
    expect(isSplitPage(doc({ splitPage: true, pageNumber: 2 }))).toBe(true);
    expect(isSplitPage(doc({ pageNumber: 1 }))).toBe(false);
    expect(isSplitPage(new Konva.Rect({ pageNumber: 1 }))).toBe(false);
  });

  it("drops runtime hooks from savedDocumentAttrs", () => {
    expect(
      savedDocumentAttrs({
        id: "doc-1",
        fileName: "a.pdf",
        onLoadListeners: [vi.fn()],
        onErrorListeners: [vi.fn()],
        getURLFunc: vi.fn(),
        suppressedDiagramAnnotationIds: ["x"],
      })
    ).toEqual({ id: "doc-1", fileName: "a.pdf", suppressedDiagramAnnotationIds: ["x"] });
  });

  it("offers Split on a whole document only", () => {
    const { unmount } = render(
      <DocumentControl
        nodes={[doc({}) as never]}
        instance={{ readOnly: false, history: { refreshMeta: vi.fn() } } as never}
      />
    );
    expect(screen.getByRole("button", { name: "Split into pages" })).toBeTruthy();
    unmount();

    render(
      <DocumentControl
        nodes={[doc({ splitPage: true, pageNumber: 2, PDFCurrentPage: 2 }) as never]}
        instance={{ readOnly: false, history: { refreshMeta: vi.fn() } } as never}
      />
    );
    expect(screen.queryByRole("button", { name: "Split into pages" })).toBeNull();
  });
});
