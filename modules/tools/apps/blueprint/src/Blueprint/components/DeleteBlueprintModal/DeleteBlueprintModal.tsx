import { ConfirmDeleteDialog } from "@/components/ConfirmDeleteDialog";

export type DeleteBlueprintModalProps = {
  /** The name shown in the question; the modal is open while this is not `null`. */
  name: string | null;
  isDeleting: boolean;
  /** Delete moves the blueprint to Recently deleted; "permanent" is Delete permanently from there. */
  variant?: "recently-deleted" | "permanent";
  onCancel: () => void;
  onConfirm: () => void;
};

/** The confirmation shown before deleting a blueprint, on Home and in a blueprint. */
export function DeleteBlueprintModal({
  name,
  isDeleting,
  variant = "recently-deleted",
  onCancel,
  onConfirm,
}: DeleteBlueprintModalProps) {
  const permanent = variant === "permanent";
  const displayName = (
    <span className="font-medium text-foreground">{name ?? "Untitled Blueprint"}</span>
  );
  return (
    <ConfirmDeleteDialog
      open={name !== null}
      title={permanent ? "Delete blueprint permanently" : "Delete blueprint"}
      description={
        permanent ? (
          <>
            Are you sure you want to permanently delete {displayName}? This is{" "}
            <strong>irreversible</strong>.
          </>
        ) : (
          <>
            Are you sure you want to delete {displayName}? You can restore it from Recently deleted.
          </>
        )
      }
      confirmLabel={permanent ? "Delete permanently" : "Delete"}
      loading={isDeleting}
      busyLabel="Deleting…"
      onCancel={onCancel}
      onConfirm={onConfirm}
      tone="danger"
    />
  );
}
