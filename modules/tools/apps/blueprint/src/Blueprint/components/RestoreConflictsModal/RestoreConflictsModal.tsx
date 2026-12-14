import { BulkSelectHeader } from "@/Blueprint/components/SelectionList/BulkSelectHeader";
import {
  Checkbox,
  ItemDescription,
  ItemLabel,
  ItemRow,
  ItemText,
  ItemTitle,
  ItemTrailing,
  ListCard,
  ListRows,
} from "@/Blueprint/components/SelectionList/selectionListStyles";
import type { RestoreConflict } from "@/Blueprint/utils/pending-save/draft-merge";
import { Button, Modal } from "@cognite/cogs.js";
import { useEffect, useState } from "react";

export type RestoreConflictsModalProps = {
  /** Items you and someone else both changed; the modal is open while there are any. */
  conflicts: readonly RestoreConflict[];
  /** Called with the keys of the items whose "mine" version is kept. */
  onResolve: (keepKeys: ReadonlySet<string>) => void;
};

function describeSides(conflict: RestoreConflict): string {
  const mine = conflict.local === undefined ? "you deleted it" : "you changed it";
  const theirs =
    conflict.server === undefined ? "someone else deleted it" : "someone else changed it";
  return `${mine[0].toUpperCase()}${mine.slice(1)}, ${theirs}`;
}

/**
 * Shown after a refresh when unsaved changes from the last session clash with changes saved by
 * someone else in the meantime. Everything else is restored without asking. The user picks, per
 * item, whether their version is kept or lost (the saved version stays). Can't be dismissed: the
 * blueprint stays closed until this is answered, so it opens on the blocking layer, above the
 * page's loading overlay.
 */
export function RestoreConflictsModal({ conflicts, onResolve }: RestoreConflictsModalProps) {
  const [keep, setKeep] = useState<Set<string>>(() => new Set(conflicts.map((c) => c.key)));

  useEffect(() => {
    setKeep(new Set(conflicts.map((c) => c.key)));
  }, [conflicts]);

  const toggle = (key: string) =>
    setKeep((prev) => {
      const next = new Set(prev);
      if (next.has(key)) next.delete(key);
      else next.add(key);
      return next;
    });

  const allSelected = conflicts.length > 0 && conflicts.every((c) => keep.has(c.key));

  return (
    <Modal
      visible={conflicts.length > 0}
      onCancel={() => undefined}
      title="Keep your unsaved changes?"
      width={560}
      // The page's load waits for this answer with the loading overlay up: it must sit above it.
      layer="blocking"
      footer={[
        <Button key="keep-selected" type="primary" onClick={() => onResolve(keep)}>
          Keep selected
        </Button>,
      ]}
    >
      <div className="space-y-3">
        <p className="m-0 text-sm text-foreground">
          Someone else saved changes to {conflicts.length === 1 ? "an item" : "items"} you also
          changed before the page reloaded. Your other unsaved changes are restored. Ticked items
          keep your version; unticked items keep the saved version.
        </p>
        <ListCard>
          <BulkSelectHeader
            selectedCount={keep.size}
            selectableCount={conflicts.length}
            allSelected={allSelected}
            itemNoun="conflicts"
            countSuffix="kept"
            onSelectAll={() => setKeep(new Set(conflicts.map((c) => c.key)))}
            onDeselectAll={() => setKeep(new Set())}
          />
          <ListRows>
            {conflicts.map((conflict) => {
              const checked = keep.has(conflict.key);
              return (
                <ItemRow key={conflict.key} $checked={checked} $disabled={false}>
                  <ItemLabel>
                    <Checkbox checked={checked} onChange={() => toggle(conflict.key)} />
                    <ItemText>
                      <ItemTitle>{conflict.label}</ItemTitle>
                      <ItemDescription>{describeSides(conflict)}</ItemDescription>
                    </ItemText>
                  </ItemLabel>
                  <ItemTrailing>
                    {checked ? "Keep mine" : "Lose mine (keep the saved version)"}
                  </ItemTrailing>
                </ItemRow>
              );
            })}
          </ListRows>
        </ListCard>
      </div>
    </Modal>
  );
}
