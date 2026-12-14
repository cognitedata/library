import { Button, Modal } from "@cognite/cogs.js";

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
    <Modal
      visible={name !== null}
      onCancel={() => !isDeleting && onCancel()}
      title={permanent ? "Delete blueprint permanently" : "Delete blueprint"}
      width={440}
      layer="confirm"
      footer={[
        <Button key="cancel" type="ghost" disabled={isDeleting} onClick={onCancel}>
          Cancel
        </Button>,
        <Button
          key="confirm"
          type="danger"
          loading={isDeleting}
          busyLabel="Deleting…"
          disabled={name === null}
          onClick={onConfirm}
        >
          {permanent ? "Delete permanently" : "Delete"}
        </Button>,
      ]}
    >
      {permanent ? (
        <p className="m-0 text-sm text-muted-foreground">
          Are you sure you want to permanently delete {displayName}? This is{" "}
          <strong>irreversible</strong>.
        </p>
      ) : (
        <p className="m-0 text-sm text-muted-foreground">
          Are you sure you want to delete {displayName}? You can restore it from Recently deleted.
        </p>
      )}
    </Modal>
  );
}
