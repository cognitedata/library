import {
  Button,
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@cognite/aura/components';
import type { ReactNode } from 'react';

export interface InvestigationProgressConfirmDialogProps {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  onConfirm: () => void;
  title?: string;
  description?: ReactNode;
  confirmLabel?: string;
}

export function InvestigationProgressConfirmDialog({
  open,
  onOpenChange,
  onConfirm,
  title = 'Change equipment or problem?',
  description = (
    <>
      This investigation already has saved evidence or analysis. Changing the asset or problem
      description may discard that progress.
    </>
  ),
  confirmLabel = 'Continue',
}: InvestigationProgressConfirmDialogProps) {
  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent>
        <DialogHeader>
          <DialogTitle>{title}</DialogTitle>
          <DialogDescription>{description}</DialogDescription>
        </DialogHeader>
        <DialogFooter>
          <Button variant="secondary" onClick={() => onOpenChange(false)}>
            Cancel
          </Button>
          <Button onClick={onConfirm}>{confirmLabel}</Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}
