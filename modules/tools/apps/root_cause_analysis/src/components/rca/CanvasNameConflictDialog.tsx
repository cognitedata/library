/**
 * Prompts the user when an industrial canvas with the same name already exists.
 */

import { Button } from '@cognite/aura/components/button';
import { Dialog, DialogContent, DialogFooter, DialogHeader, DialogTitle } from '@cognite/aura/components/dialog';
import { Loader } from '@cognite/aura/components/loader';
import { IconAlertTriangle } from '@tabler/icons-react';

import type { CanvasSummary } from '@/canvas-builder';
import { RcaCanvasExportProgressIndicator } from '@/components/rca/RcaCanvasExportProgressIndicator';
import type { RcaCanvasExportProgress } from '@/services/rcaCanvasExportProgress';

export interface CanvasNameConflictDialogProps {
  open: boolean;
  canvasName: string;
  conflicts: CanvasSummary[];
  canOverwrite: boolean;
  isBusy: boolean;
  busyLabel?: string;
  progress?: RcaCanvasExportProgress | null;
  onOverwrite: () => void;
  onCreateNewName: () => void;
  onCancel: () => void;
}

export function CanvasNameConflictDialog({
  open,
  canvasName,
  conflicts,
  canOverwrite,
  isBusy,
  busyLabel = 'Creating canvas…',
  progress = null,
  onOverwrite,
  onCreateNewName,
  onCancel,
}: CanvasNameConflictDialogProps) {
  const multipleMatches = conflicts.length > 1;

  return (
    <Dialog
      open={open}
      onOpenChange={(nextOpen) => {
        if (!nextOpen && !isBusy) {
          onCancel();
        }
      }}
    >
      <DialogContent className="max-w-md print:hidden" showCloseButton={!isBusy}>
        <div className="relative">
          {isBusy && (
            <div
              className="absolute inset-0 z-10 flex flex-col items-center justify-center gap-4 rounded-lg bg-background/85 p-6 backdrop-blur-[2px]"
              aria-live="polite"
              aria-busy="true"
            >
              {progress ? (
                <RcaCanvasExportProgressIndicator progress={progress} className="w-full" />
              ) : (
                <>
                  <Loader size={24} />
                  <p className="text-sm font-medium text-foreground">{busyLabel}</p>
                </>
              )}
            </div>
          )}

          <DialogHeader>
            <div className="flex items-start gap-3">
              <IconAlertTriangle className="mt-0.5 size-5 shrink-0 text-amber-500" aria-hidden />
              <div>
                <DialogTitle>Canvas already exists</DialogTitle>
                <p className="mt-1 text-sm text-muted-foreground">
                  A canvas named{' '}
                  <span className="font-medium text-foreground">{canvasName}</span>{' '}
                  already exists in CDF.
                </p>
              </div>
            </div>
          </DialogHeader>

          {multipleMatches && (
            <p className="text-xs text-muted-foreground">
              {conflicts.length} canvases share this name. Choose a new name to avoid overwriting
              the wrong canvas.
            </p>
          )}

          <DialogFooter className="flex-col gap-2 sm:flex-row sm:flex-wrap sm:justify-end">
            <Button type="button" variant="secondary" onClick={onCancel} disabled={isBusy}>
              Cancel
            </Button>
            {canOverwrite && (
              <Button type="button" variant="secondary" onClick={onOverwrite} disabled={isBusy}>
                Overwrite existing
              </Button>
            )}
            <Button type="button" onClick={onCreateNewName} disabled={isBusy}>
              Create new
            </Button>
          </DialogFooter>
        </div>
      </DialogContent>
    </Dialog>
  );
}
