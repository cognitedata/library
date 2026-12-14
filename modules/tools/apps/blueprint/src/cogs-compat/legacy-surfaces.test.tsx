import { ConfirmDeleteDialog } from "@/components/ConfirmDeleteDialog";
import { isBlockingSurfaceOpen, resetBlockingSurfacesForTests } from "@/utils/blocking-surfaces";
import { render } from "@testing-library/react";
import type { ReactNode } from "react";
import { afterEach, describe, expect, it, vi } from "vitest";

import { Drawer } from "./legacy-drawer";
import { BLOCKING_DIALOG_CLASS, CONFIRM_DIALOG_CLASS, Modal } from "./legacy-modal";

// Minimal stand-ins: these tests are about registration, not the Cogs markup.
vi.mock("@cognite/cogs-real", () => ({
  Modal: ({
    visible,
    className,
    children,
  }: { visible?: boolean; className?: string; children?: ReactNode }) =>
    visible ? (
      <div className={["cogs-modal", className].filter(Boolean).join(" ")}>{children}</div>
    ) : null,
  Drawer: ({ visible, children }: { visible?: boolean; children?: ReactNode }) =>
    visible ? <div className="cogs-drawer">{children}</div> : null,
}));

// ConfirmDeleteDialog imports the compat layer by its package name.
vi.mock("@cognite/cogs.js", async () => {
  const modal = await import("./legacy-modal");
  return {
    Modal: modal.Modal,
    Button: ({ children, onClick }: { children?: ReactNode; onClick?: () => void }) => (
      <button type="button" onClick={onClick}>
        {children}
      </button>
    ),
  };
});

describe("compat surfaces register as blocking", () => {
  afterEach(() => resetBlockingSurfacesForTests());

  it("a Modal counts while visible", () => {
    const { rerender, unmount } = render(<Modal visible={false} title="Share" />);
    expect(isBlockingSurfaceOpen()).toBe(false);
    rerender(<Modal visible title="Share" />);
    expect(isBlockingSurfaceOpen()).toBe(true);
    rerender(<Modal visible={false} title="Share" />);
    expect(isBlockingSurfaceOpen()).toBe(false);
    rerender(<Modal visible title="Share" />);
    unmount();
    expect(isBlockingSurfaceOpen()).toBe(false);
  });

  it("a Drawer counts while visible", () => {
    const { rerender } = render(<Drawer visible title="Comments" />);
    expect(isBlockingSurfaceOpen()).toBe(true);
    rerender(<Drawer visible={false} title="Comments" />);
    expect(isBlockingSurfaceOpen()).toBe(false);
  });

  it("ConfirmDeleteDialog opens on the confirm layer and counts while open", () => {
    const { container, rerender } = render(
      <ConfirmDeleteDialog
        open
        title="Delete shape?"
        description="Remove it."
        onConfirm={vi.fn()}
        onCancel={vi.fn()}
      />
    );
    expect(isBlockingSurfaceOpen()).toBe(true);
    expect(container.querySelector(`.cogs-modal.${CONFIRM_DIALOG_CLASS}`)).not.toBeNull();
    rerender(
      <ConfirmDeleteDialog
        open={false}
        title="Delete shape?"
        description="Remove it."
        onConfirm={vi.fn()}
        onCancel={vi.fn()}
      />
    );
    expect(isBlockingSurfaceOpen()).toBe(false);
  });

  it("a plain modal stays on the modal layer", () => {
    const { container } = render(<Modal visible title="Share" />);
    expect(container.querySelector(`.${CONFIRM_DIALOG_CLASS}`)).toBeNull();
    expect(container.querySelector(`.${BLOCKING_DIALOG_CLASS}`)).toBeNull();
  });

  it('layer="blocking" marks the dialog for the layer above the page overlays and counts while open', () => {
    const { container, rerender } = render(
      <Modal visible layer="blocking" className="own-class" title="Keep your unsaved changes?" />
    );
    const dialog = container.querySelector(`.cogs-modal.${BLOCKING_DIALOG_CLASS}`);
    expect(dialog).not.toBeNull();
    expect(dialog?.classList.contains("own-class")).toBe(true);
    expect(dialog?.classList.contains(CONFIRM_DIALOG_CLASS)).toBe(false);
    expect(isBlockingSurfaceOpen()).toBe(true);
    rerender(<Modal visible={false} layer="blocking" title="Keep your unsaved changes?" />);
    expect(isBlockingSurfaceOpen()).toBe(false);
  });
});
