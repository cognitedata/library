import { Button, Modal } from "@cognite/cogs.js";

export type ConfirmNavigationDialogProps = {
  open: boolean;
  title: string;
  description: string;
  confirmLabel: string;
  cancelLabel: string;
  onConfirm: () => void;
  onCancel: () => void;
};

export function ConfirmNavigationDialog({
  open,
  title,
  description,
  confirmLabel,
  cancelLabel,
  onConfirm,
  onCancel,
}: ConfirmNavigationDialogProps) {
  return (
    <Modal
      visible={open}
      onCancel={onCancel}
      title={title}
      width={440}
      layer="confirm"
      footer={[
        <Button key="cancel" type="ghost" onClick={onCancel}>
          {cancelLabel}
        </Button>,
        <Button key="confirm" type="primary" onClick={onConfirm}>
          {confirmLabel}
        </Button>,
      ]}
    >
      <p className="m-0 text-sm text-muted-foreground">{description}</p>
    </Modal>
  );
}
