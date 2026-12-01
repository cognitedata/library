import { Button } from '@cognite/aura/components/button';
import { Dialog, DialogContent, DialogHeader, DialogTitle } from '@cognite/aura/components/dialog';
import { IconExternalLink } from '@tabler/icons-react';

import { RcaCanvasExportProgressIndicator } from '@/components/rca/RcaCanvasExportProgressIndicator';
import type { RcaCanvasExportProgress } from '@/services/rcaCanvasExportProgress';

export interface RcaCanvasExportProgressDialogProps {
  open: boolean;
  progress: RcaCanvasExportProgress | null;
  canvasLink?: string | null;
  onOpenCanvas?: () => void;
  onDismiss?: () => void;
}

export function RcaCanvasExportProgressDialog({
  open,
  progress,
  canvasLink,
  onOpenCanvas,
  onDismiss,
}: RcaCanvasExportProgressDialogProps) {
  const isReady = Boolean(canvasLink);
  const isOpen = open && (progress !== null || isReady);

  return (
    <Dialog
      open={isOpen}
      onOpenChange={(nextOpen) => {
        if (!nextOpen) {
          onDismiss?.();
        }
      }}
    >
      <DialogContent className="max-w-md print:hidden" showCloseButton={isReady}>
        {isReady ? (
          <div className="flex flex-col gap-4">
            <DialogHeader>
              <DialogTitle>Industrial canvas ready</DialogTitle>
              <p className="text-sm text-muted-foreground">
                Your investigation has been exported to Industrial Canvas. Open it
                in Fusion when you are ready to review it.
              </p>
            </DialogHeader>
            <Button type="button" className="w-full" onClick={onOpenCanvas}>
              <IconExternalLink className="mr-2 size-4" aria-hidden />
              Open in Fusion
            </Button>
          </div>
        ) : (
          <>
            <DialogHeader>
              <DialogTitle>Preparing industrial canvas</DialogTitle>
              <p className="text-sm text-muted-foreground">
                This may take a moment while evidence is placed on the canvas.
              </p>
            </DialogHeader>
            {progress ? <RcaCanvasExportProgressIndicator progress={progress} /> : null}
          </>
        )}
      </DialogContent>
    </Dialog>
  );
}
