import { ConfirmDeleteDialog } from "@/components/ConfirmDeleteDialog";

export type ConfirmNavigationDialogProps = {
  open: boolean;
  title: string;
  description: string;
  confirmLabel: string;
  cancelLabel: string;
  onConfirm: () => void;
  onCancel: () => void;
};

export function ConfirmNavigationDialog(props: ConfirmNavigationDialogProps) {
  return <ConfirmDeleteDialog {...props} tone="primary" />;
}
