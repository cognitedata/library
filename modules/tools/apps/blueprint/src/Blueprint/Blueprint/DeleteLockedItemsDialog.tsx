import { useEffect } from "react";
import { useRecoilState } from "recoil";

import { pendingLockedDeleteAtom } from "@/Blueprint/state";
import { ConfirmDeleteDialog } from "@/components/ConfirmDeleteDialog";

const plural = (n: number, one: string, many: string) =>
  `${n.toLocaleString()} ${n === 1 ? one : many}`;

function wording(lockedCount: number, sheetCount: number, lockedSheetCount: number): string {
  const items = plural(lockedCount, "locked item", "locked items");
  if (lockedSheetCount > 0) {
    const sheets = plural(lockedSheetCount, "locked sheet", "locked sheets");
    return `${lockedCount > 0 ? `${sheets} and ${items}` : sheets} will be deleted.`;
  }
  if (sheetCount === 0) return `${items} will be deleted.`;
  return `${items} on ${sheetCount === 1 ? "this sheet" : "these sheets"} will be deleted too.`;
}

/** Asks before a delete takes locked items with it; Cancel deletes nothing. */
export function DeleteLockedItemsDialog() {
  const [pending, setPending] = useRecoilState(pendingLockedDeleteAtom);
  const close = () => setPending(null);
  // The request belongs to this page's canvas: leaving the page (Back, another blueprint) drops it.
  useEffect(() => () => setPending(null), [setPending]);
  return (
    <ConfirmDeleteDialog
      open={pending !== null}
      title="Delete locked items?"
      description={
        pending
          ? wording(pending.lockedCount, pending.sheetCount, pending.lockedSheetCount ?? 0)
          : ""
      }
      onCancel={close}
      onConfirm={() => {
        pending?.confirm();
        close();
      }}
    />
  );
}
