import { renderWithProviders, screen } from "@/test-utils/renderWithProviders";
import userEvent from "@testing-library/user-event";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { COMMENTS_UNAVAILABLE_REASON, CommentControl } from "./CommentControl";

const instance = {} as never;

describe("CommentControl", () => {
  const openCommentPanel = vi.fn();

  beforeEach(() => {
    vi.clearAllMocks();
  });

  it("stays in its slot, disabled with a reason, when the shape id cannot be resolved", () => {
    renderWithProviders(
      <CommentControl
        nodes={[]}
        instance={instance}
        openCommentPanel={openCommentPanel}
        commentCount={0}
      />
    );
    expect(screen.getByLabelText("Comments")).toBeDisabled();
    expect(document.querySelector("[data-disabled-reason]")).toHaveAttribute(
      "data-disabled-reason",
      COMMENTS_UNAVAILABLE_REASON
    );
  });

  it("uses shapeId prop when provided", async () => {
    const user = userEvent.setup();
    renderWithProviders(
      <CommentControl
        nodes={[]}
        instance={instance}
        shapeId="shape-prop"
        openCommentPanel={openCommentPanel}
        commentCount={0}
      />
    );
    await user.click(screen.getByLabelText("Comments"));
    expect(openCommentPanel).toHaveBeenCalledWith("shape-prop");
  });

  it("falls back to first node id when shapeId prop is omitted", async () => {
    const user = userEvent.setup();
    const node = { id: () => "node-1" } as never;
    renderWithProviders(
      <CommentControl
        nodes={[node]}
        instance={instance}
        openCommentPanel={openCommentPanel}
        commentCount={0}
      />
    );
    await user.click(screen.getByLabelText("Comments"));
    expect(openCommentPanel).toHaveBeenCalledWith("node-1");
  });

  it("does not show badge when comment count is zero", () => {
    renderWithProviders(
      <CommentControl
        nodes={[]}
        instance={instance}
        shapeId="s1"
        openCommentPanel={openCommentPanel}
        commentCount={0}
      />
    );
    expect(screen.queryByText("0")).not.toBeInTheDocument();
  });

  it("shows comment count badge when count is positive", () => {
    renderWithProviders(
      <CommentControl
        nodes={[]}
        instance={instance}
        shapeId="s1"
        openCommentPanel={openCommentPanel}
        commentCount={5}
      />
    );
    expect(screen.getByText("5")).toBeInTheDocument();
  });

  it("caps badge at 99+ for large counts", () => {
    renderWithProviders(
      <CommentControl
        nodes={[]}
        instance={instance}
        shapeId="s1"
        openCommentPanel={openCommentPanel}
        commentCount={120}
      />
    );
    expect(screen.getByText("99+")).toBeInTheDocument();
  });
});
