import { Button, Modal } from "@cognite/cogs.js";
import type { ReactNode } from "react";
import { useCallback, useEffect, useState } from "react";

export type ConfirmDeleteDialogProps = {
  open: boolean;
  title: string;
  description: ReactNode;
  onConfirm: () => void;
  onCancel: () => void;
  loading?: boolean;
  busyLabel?: string;
  confirmLabel?: string;
  cancelLabel?: string;
  tone?: "danger" | "primary";
};

export function ConfirmDeleteDialog({
  open,
  title,
  description,
  onConfirm,
  onCancel,
  loading = false,
  busyLabel,
  confirmLabel = "Delete",
  cancelLabel = "Cancel",
  tone = "danger",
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
      onCancel={() => !loading && onCancel()}
      title={title}
      width={440}
      layer="confirm"
      footer={[
        <Button key="cancel" type="ghost" onClick={onCancel} disabled={loading}>
          {cancelLabel}
        </Button>,
        <Button
          key="confirm"
          type={tone}
          onClick={handleConfirm}
          loading={loading}
          busyLabel={busyLabel}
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
