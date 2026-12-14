import type { CogniteOrnate } from "@/ornate";
import { renderWithProviders } from "@/test-utils/renderWithProviders";
import type { MutableRefObject } from "react";
import { describe, expect, it } from "vitest";

import { CommentBubbleOverlay } from "./CommentBubbleOverlay";

describe("CommentBubbleOverlay", () => {
  it("renders nothing (placeholder overlay)", () => {
    const ornateViewer = { current: undefined } as MutableRefObject<CogniteOrnate | undefined>;
    const { container } = renderWithProviders(
      <CommentBubbleOverlay ornateViewer={ornateViewer} commentsByShapeId={new Map()} />
    );
    expect(container.firstChild).toBeNull();
  });
});
