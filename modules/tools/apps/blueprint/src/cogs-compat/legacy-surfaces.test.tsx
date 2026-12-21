import { ConfirmDeleteDialog } from "@/components/ConfirmDeleteDialog";
import { isBlockingSurfaceOpen, resetBlockingSurfacesForTests } from "@/utils/blocking-surfaces";
import { render } from "@testing-library/react";
import type { ReactNode } from "react";
import { afterEach, describe, expect, it, vi } from "vitest";

import { Drawer } from "./legacy-drawer";
import { BLOCKING_DIALOG_CLASS, CONFIRM_DIALOG_CLASS, Modal } from "./legacy-modal";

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

  it("Modal and Drawer count while visible and clear on unmount", () => {
    const { rerender, unmount } = render(<Modal visible={false} title="Share" />);
    expect(isBlockingSurfaceOpen()).toBe(false);
    rerender(<Modal visible title="Share" />);
    expect(isBlockingSurfaceOpen()).toBe(true);
    unmount();
    expect(isBlockingSurfaceOpen()).toBe(false);

    const drawer = render(<Drawer visible title="Comments" />);
    expect(isBlockingSurfaceOpen()).toBe(true);
    drawer.rerender(<Drawer visible={false} title="Comments" />);
    expect(isBlockingSurfaceOpen()).toBe(false);
  });

  it("ConfirmDeleteDialog and blocking layer modals apply expected layer classes", () => {
    const { container, unmount } = render(
      <ConfirmDeleteDialog
        open
        title="Delete?"
        description="Remove."
        onConfirm={vi.fn()}
        onCancel={vi.fn()}
      />
    );
    expect(container.querySelector(`.cogs-modal.${CONFIRM_DIALOG_CLASS}`)).not.toBeNull();
    unmount();

    const blocking = render(<Modal visible layer="blocking" title="Unsaved" />);
    expect(blocking.container.querySelector(`.cogs-modal.${BLOCKING_DIALOG_CLASS}`)).not.toBeNull();
    expect(isBlockingSurfaceOpen()).toBe(true);
  });
});
