import { Button } from '@cognite/aura/components/button';
import { Dialog, DialogContent, DialogFooter, DialogHeader, DialogTitle } from '@cognite/aura/components/dialog';
import { Label } from '@cognite/aura/components/label';
import { Textarea } from '@cognite/aura/components/textarea';

import {
  AssetResolvingBadge,
  SelectionDetailBadge,
} from '@/components/incident/SelectionDetailBadge';
import { UnifiedIntakeSearch } from '@/components/incident/UnifiedIntakeSearch';
import { useChangeStartingPointViewModel } from '@/hooks/useChangeStartingPointViewModel';
import {
  buildIntakeSelectionFromAsset,
  buildIntakeSelectionFromNotification,
  FULL_WIDTH_INTAKE_CHIP_CONTEXT,
} from '@/services/intakeSelection';
import type { StartingPointData } from '@/types/startingPoint';

export interface ChangeStartingPointDialogProps {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  startingPoint: StartingPointData;
  onSave: (startingPoint: StartingPointData) => void;
}

export function ChangeStartingPointDialog({
  open,
  onOpenChange,
  startingPoint,
  onSave,
}: ChangeStartingPointDialogProps) {
  const {
    selectedNotification,
    resolvedAsset,
    problemDescription,
    isResolvingAsset,
    resolveError,
    showUnifiedSearch,
    needsManualAsset,
    canSave,
    setProblemDescription,
    handleSelectResult,
    handleManualAssetSelect,
    clearSelection,
    clearAssetOnly,
    saveChanges,
  } = useChangeStartingPointViewModel({
    initialStartingPoint: startingPoint,
    onSave: (next) => {
      onSave(next);
      onOpenChange(false);
    },
  });

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="max-w-xl overflow-hidden">
        <DialogHeader>
          <DialogTitle>Update Starting Point</DialogTitle>
        </DialogHeader>

        <div className="flex min-w-0 flex-col gap-5">
          {showUnifiedSearch ? (
            <UnifiedIntakeSearch enabled={open} onSelectResult={handleSelectResult} />
          ) : (
            <div className="flex w-full flex-col gap-3">
              {selectedNotification && (
                <SelectionDetailBadge
                  {...buildIntakeSelectionFromNotification(
                    selectedNotification,
                    FULL_WIDTH_INTAKE_CHIP_CONTEXT,
                  )}
                  fullWidth
                  onClear={clearSelection}
                />
              )}
              {resolvedAsset && (
                <SelectionDetailBadge
                  {...buildIntakeSelectionFromAsset(resolvedAsset, FULL_WIDTH_INTAKE_CHIP_CONTEXT)}
                  fullWidth
                  onClear={selectedNotification ? clearAssetOnly : clearSelection}
                />
              )}
              {isResolvingAsset && !resolvedAsset && <AssetResolvingBadge />}
              {needsManualAsset && (
                <div className="flex flex-col gap-2">
                  <p className="text-sm text-muted-foreground">
                    No asset linked to this notification. Search for an asset to continue.
                  </p>
                  <UnifiedIntakeSearch
                    enabled={open}
                    assetOnly
                    inputId="change-manual-asset-search"
                    label="Search assets"
                    placeholder="Search assets by ID or name…"
                    onSelectResult={(result) => {
                      if (result.kind === 'asset') {
                        handleManualAssetSelect(result.asset);
                      }
                    }}
                  />
                </div>
              )}
              {resolveError && (
                <p className="text-sm text-destructive" role="alert">
                  {resolveError}
                </p>
              )}
            </div>
          )}

          <div className="flex flex-col gap-2">
            <Label htmlFor="change-problem-description">Problem description</Label>
            <Textarea
              id="change-problem-description"
              rows={6}
              className="min-h-[8.5rem] w-full max-w-full"
              value={problemDescription}
              onChange={(event) => setProblemDescription(event.target.value)}
              placeholder="Describe the failure or anomaly"
            />
          </div>
        </div>

        <DialogFooter>
          <Button variant="secondary" onClick={() => onOpenChange(false)}>
            Cancel
          </Button>
          <Button disabled={!canSave} onClick={saveChanges}>
            Save changes
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}
