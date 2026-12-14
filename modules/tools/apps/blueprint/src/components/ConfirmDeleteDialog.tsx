import { Button, Modal } from "@cognite/cogs.js";
import { useCallback, useEffect, useState } from "react";

export type ConfirmDeleteDialogProps = {
  open: boolean;
  title: string;
  description: string;
  onConfirm: () => void;
  onCancel: () => void;
  loading?: boolean;
  confirmLabel?: string;
  cancelLabel?: string;
};

export function ConfirmDeleteDialog({
  open,
  title,
  description,
  onConfirm,
  onCancel,
  loading = false,
  confirmLabel = "Delete",
  cancelLabel = "Cancel",
}: ConfirmDeleteDialogProps) {
  const [confirmLocked, setConfirmLocked] = useState(false);

  useEffect(() => {
    if (!open) {
      setConfirmLocked(false);
    }
  }, [open]);

  const handleConfirm = useCallback(() => {
    if (loading || confirmLocked) return;
    setConfirmLocked(true);
    onConfirm();
  }, [loading, confirmLocked, onConfirm]);

  return (
    <Modal
      visible={open}
      onCancel={onCancel}
      title={title}
      width={440}
      layer="confirm"
      footer={[
        <Button key="cancel" type="ghost" onClick={onCancel} disabled={loading}>
          {cancelLabel}
        </Button>,
        <Button
          key="confirm"
          type="danger"
          onClick={handleConfirm}
          loading={loading}
          disabled={loading || confirmLocked}
        >
          {confirmLabel}
        </Button>,
      ]}
    >
      <p className="m-0 text-sm text-muted-foreground">{description}</p>
    </Modal>
  );
}
