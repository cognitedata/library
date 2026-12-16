import { renderWithProviders, screen } from "@/test-utils/renderWithProviders";
import Konva from "konva";
import type { MutableRefObject } from "react";
import { describe, expect, it, vi } from "vitest";

import type { CogniteOrnate } from "@/ornate";

import { PinnedShapeCardHeaderActions } from "./PinnedShapeCardHeaderActions";

describe("PinnedShapeCardHeaderActions", () => {
  it("renders Link, comments and More actions (with delete inside) when node exists", () => {
    const layer = new Konva.Layer();
    const node = new Konva.Rect({ id: "shape-1", type: "RECT", coreAssetExternalId: "asset-1" });
    layer.add(node);
    const ornateViewerRef: MutableRefObject<CogniteOrnate | undefined> = {
      current: {
        getNodeById: vi.fn().mockReturnValue(node),
        layers: { main: layer },
        stage: { on: vi.fn(), off: vi.fn() },
        readOnly: false,
      } as unknown as CogniteOrnate,
    };

    renderWithProviders(
      <PinnedShapeCardHeaderActions
        shapeId="shape-1"
        ornateViewerRef={ornateViewerRef}
        canDelete
        resolveCommentCount={() => 2}
        deleteShapes={vi.fn()}
        onOpenCommentPanel={vi.fn()}
      />
    );

    // Link opens the shape's link panel (the resource, its web links, Open in Search).
    expect(screen.getByRole("button", { name: "Link" })).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: /Open asset in Search/i })).not.toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Comments" })).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "More actions" })).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: /^Delete$/i })).not.toBeInTheDocument();
    expect(screen.getByLabelText("Delete")).toBeInTheDocument();
    expect(screen.getByLabelText("Lock")).toHaveAttribute("disabled");
  });

  it("hides delete when canDelete is false", () => {
    const layer2 = new Konva.Layer();
    const node2 = new Konva.Rect({ id: "shape-2", type: "RECT" });
    layer2.add(node2);
    const ornateViewerRef: MutableRefObject<CogniteOrnate | undefined> = {
      current: {
        getNodeById: vi.fn().mockReturnValue(node2),
        layers: { main: layer2 },
        stage: { on: vi.fn(), off: vi.fn() },
        readOnly: false,
      } as unknown as CogniteOrnate,
    };

    renderWithProviders(
      <PinnedShapeCardHeaderActions
        shapeId="shape-2"
        ornateViewerRef={ornateViewerRef}
        canDelete={false}
        resolveCommentCount={() => 0}
        deleteShapes={vi.fn()}
      />
    );

    expect(screen.queryByLabelText("Delete")).not.toBeInTheDocument();
  });
});
