import { Button } from '@cognite/aura/components/button';
import { IconPencil } from '@tabler/icons-react';
import type { ReactNode } from 'react';
import { useState } from 'react';

import { ChangeStartingPointDialog } from '@/components/incident/ChangeStartingPointDialog';
import { InvestigationProgressConfirmDialog } from '@/components/investigation/InvestigationProgressConfirmDialog';
import { InvestigationStartingPointSummary } from '@/components/investigation/InvestigationStartingPointSummary';
import { ProblemDescriptionPanel } from '@/components/investigation/ProblemDescriptionPanel';
import { useNavigation } from '@/hooks/useNavigation';
import { hasInvestigationProgress } from '@/services/investigationNavigation';
import type { AssetSummary } from '@/types/asset';
import type { StartingPointData, StartingPointNotification } from '@/types/startingPoint';

export interface InvestigationStartingPointBlockProps {
  asset: AssetSummary;
  problemDescription: string;
  notification?: StartingPointNotification;
  trailing?: ReactNode;
}

export function InvestigationStartingPointBlock({
  asset,
  problemDescription,
  notification,
  trailing,
}: InvestigationStartingPointBlockProps) {
  const {
    startingPoint,
    updateStartingPoint,
    activeSessionKey,
    investigationEvidenceCache,
    rcaCache,
  } = useNavigation();

  const [confirmChangeOpen, setConfirmChangeOpen] = useState(false);
  const [editDialogOpen, setEditDialogOpen] = useState(false);

  const needsChangeConfirmation = hasInvestigationProgress(
    activeSessionKey,
    investigationEvidenceCache,
    rcaCache,
  );

  const openEditDialog = () => {
    setEditDialogOpen(true);
  };

  const handleChangeSelection = () => {
    if (needsChangeConfirmation) {
      setConfirmChangeOpen(true);
      return;
    }
    openEditDialog();
  };

  const handleConfirmChange = () => {
    setConfirmChangeOpen(false);
    openEditDialog();
  };

  const handleSaveStartingPoint = (next: StartingPointData) => {
    void updateStartingPoint(next);
  };

  return (
    <>
      <div className="flex flex-col gap-4">
        <div className="flex flex-col gap-2">
          <div className="flex justify-end">
            <Button
              type="button"
              variant="ghost"
              size="sm"
              onClick={handleChangeSelection}
              className="shrink-0"
            >
              <IconPencil className="h-4 w-4" aria-hidden />
              Edit starting point
            </Button>
          </div>
          <InvestigationStartingPointSummary
            chipLayout="full-width"
            includeProblemDescription={false}
            asset={asset}
            problemDescription={problemDescription}
            notification={notification}
            trailing={trailing}
          />
        </div>
        <ProblemDescriptionPanel description={problemDescription} />
      </div>

      <InvestigationProgressConfirmDialog
        open={confirmChangeOpen}
        onOpenChange={setConfirmChangeOpen}
        onConfirm={handleConfirmChange}
      />

      {editDialogOpen && startingPoint && (
        <ChangeStartingPointDialog
          open={editDialogOpen}
          onOpenChange={setEditDialogOpen}
          startingPoint={startingPoint}
          onSave={handleSaveStartingPoint}
        />
      )}
    </>
  );
}
