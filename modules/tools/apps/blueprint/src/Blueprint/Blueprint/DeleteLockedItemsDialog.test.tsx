import { fireEvent, render, screen } from "@testing-library/react";
import { RecoilRoot, useSetRecoilState } from "recoil";
import { describe, expect, it, vi } from "vitest";

import { type PendingLockedDelete, pendingLockedDeleteAtom } from "@/Blueprint/state";
import { DeleteLockedItemsDialog } from "./DeleteLockedItemsDialog";

function Open({ pending }: { pending: PendingLockedDelete }) {
  const set = useSetRecoilState(pendingLockedDeleteAtom);
  return (
    <button type="button" onClick={() => set(pending)}>
      open
    </button>
  );
}

const renderDialog = (pending: PendingLockedDelete) => {
  render(
    <RecoilRoot>
      <Open pending={pending} />
      <DeleteLockedItemsDialog />
    </RecoilRoot>
  );
  fireEvent.click(screen.getByText("open"));
};

describe("DeleteLockedItemsDialog", () => {
  it("is closed until a delete is pending", () => {
    render(
      <RecoilRoot>
        <DeleteLockedItemsDialog />
      </RecoilRoot>
    );
    expect(screen.queryByText("Delete locked items?")).toBeNull();
  });

  it("names the locked items on the sheet and deletes on Delete", () => {
    const confirm = vi.fn();
    renderDialog({ lockedCount: 3, sheetCount: 1, confirm });
    expect(screen.getByText("Delete locked items?")).toBeTruthy();
    expect(screen.getByText("3 locked items on this sheet will be deleted too.")).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: "Delete" }));
    expect(confirm).toHaveBeenCalledTimes(1);
    expect(screen.queryByText("Delete locked items?")).toBeNull();
  });

  it("deletes nothing on Cancel", () => {
    const confirm = vi.fn();
    renderDialog({ lockedCount: 1, sheetCount: 1, confirm });
    expect(screen.getByText("1 locked item on this sheet will be deleted too.")).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: "Cancel" }));
    expect(confirm).not.toHaveBeenCalled();
    expect(screen.queryByText("Delete locked items?")).toBeNull();
  });

  it("words selected locked items and locked sheets", () => {
    renderDialog({ lockedCount: 2, sheetCount: 0, confirm: vi.fn() });
    expect(screen.getByText("2 locked items will be deleted.")).toBeTruthy();
  });

  it("words a locked sheet", () => {
    renderDialog({ lockedCount: 0, sheetCount: 1, lockedSheetCount: 1, confirm: vi.fn() });
    expect(screen.getByText("1 locked sheet will be deleted.")).toBeTruthy();
  });

  it("words locked sheets together with the locked items on them", () => {
    renderDialog({ lockedCount: 3, sheetCount: 2, lockedSheetCount: 2, confirm: vi.fn() });
    expect(screen.getByText("2 locked sheets and 3 locked items will be deleted.")).toBeTruthy();
  });

  it("words several sheets and a host that is not a sheet", () => {
    renderDialog({ lockedCount: 2, sheetCount: 2, confirm: vi.fn() });
    expect(screen.getByText("2 locked items on these sheets will be deleted too.")).toBeTruthy();
  });
});
