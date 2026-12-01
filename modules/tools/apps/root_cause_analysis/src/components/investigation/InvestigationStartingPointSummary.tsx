import type { ReactNode } from 'react';

import {
  SelectionDetailBadge,
} from '@/components/incident/SelectionDetailBadge';
import { ProblemDescriptionPanel } from '@/components/investigation/ProblemDescriptionPanel';
import { cn } from '@/lib/utils';
import {
  buildIntakeSelectionFromAsset,
  buildIntakeSelectionFromNotification,
} from '@/services/intakeSelection';
import type { AssetSummary } from '@/types/asset';
import type { StartingPointNotification } from '@/types/startingPoint';

export type InvestigationStartingPointChipLayout = 'compact' | 'full-width';

export interface InvestigationStartingPointSummaryProps {
  asset: AssetSummary;
  problemDescription: string;
  notification?: StartingPointNotification;
  trailing?: ReactNode;
  chipLayout?: InvestigationStartingPointChipLayout;
  includeProblemDescription?: boolean;
  className?: string;
}

export function InvestigationStartingPointSummary({
  asset,
  problemDescription,
  notification,
  trailing,
  chipLayout = 'compact',
  includeProblemDescription = true,
  className,
}: InvestigationStartingPointSummaryProps) {
  const fullWidth = chipLayout === 'full-width';
  const assetDisplay = buildIntakeSelectionFromAsset(
    {
      space: asset.space,
      externalId: asset.externalId,
      name: asset.name,
      description: asset.description ?? '',
    },
    { fullWidth },
  );

  const selectionChips = fullWidth ? (
    <div
      className={cn(
        'grid gap-2',
        notification ? 'grid-cols-1 sm:grid-cols-2' : 'grid-cols-1',
      )}
      data-testid="starting-point-selection-grid"
    >
      {notification ? (
        <SelectionDetailBadge
          {...buildIntakeSelectionFromNotification(notification)}
          fullWidth
        />
      ) : null}
      <SelectionDetailBadge {...assetDisplay} fullWidth />
    </div>
  ) : (
    <>
      {notification ? (
        <div>
          <SelectionDetailBadge
            {...buildIntakeSelectionFromNotification(notification)}
          />
        </div>
      ) : null}
      <div>
        <SelectionDetailBadge {...assetDisplay} />
      </div>
    </>
  );

  return (
    <div className={cn('flex flex-col gap-2', className)}>
      {selectionChips}
      {trailing && <div>{trailing}</div>}
      {includeProblemDescription && (
        <ProblemDescriptionPanel
          description={problemDescription}
          className={fullWidth ? 'mt-1' : undefined}
        />
      )}
    </div>
  );
}
