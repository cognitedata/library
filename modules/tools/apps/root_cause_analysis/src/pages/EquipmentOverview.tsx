import { Button } from '@cognite/aura/components/button';
import { Loader } from '@cognite/aura/components/loader';
import { IconAlertCircle, IconRefresh } from '@tabler/icons-react';
import { useMemo, type ReactNode } from 'react';

import { AssetPropertyList } from '@/components/equipment/AssetPropertyList';
import { ISO14224Panels } from '@/components/equipment/ISO14224Panels';
import { InvestigationStartingPointBlock } from '@/components/investigation/InvestigationStartingPointBlock';
import { StartDataRetrievalButton } from '@/components/investigation/StartDataRetrievalButton';
import { StreamingActionBar } from '@/components/ui/StreamingText';
import { useAssetDetails } from '@/hooks/useAssetDetails';
import { useNavigation } from '@/hooks/useNavigation';
import { cn } from '@/lib/utils';
import { resolveIsoClassHint } from '@/utils/resolveIsoClassHint';

const EQUIPMENT_OVERVIEW_INSTRUCTION =
  "Take a look at the asset details — when you're ready, let's pull the operational data.";

export function EquipmentOverview() {
  const {
    activeFlow,
    startingPoint,
    selectedAsset,
    problemDescription,
    navigate,
  } = useNavigation();

  const assetRef = selectedAsset
    ? { space: selectedAsset.space, externalId: selectedAsset.externalId }
    : null;

  const { data: resolvedAsset, isLoading, error, refetch, isFetching } = useAssetDetails(assetRef);

  const isoClassHint = useMemo(() => {
    if (!resolvedAsset) return selectedAsset?.description ?? selectedAsset?.name;
    return resolveIsoClassHint(resolvedAsset, selectedAsset);
  }, [resolvedAsset, selectedAsset]);

  if (activeFlow !== 'investigation') {
    return (
      <EquipmentOverviewScrollShell className="max-w-3xl items-center gap-4 p-8 text-center">
        <p className="text-sm text-muted-foreground">
          No active investigation. Start from the landing page to select an asset.
        </p>
        <Button variant="secondary" onClick={() => navigate('landing')}>
          Back to home
        </Button>
      </EquipmentOverviewScrollShell>
    );
  }

  if (!selectedAsset) {
    return (
      <EquipmentOverviewScrollShell className="max-w-3xl items-center gap-4 p-8 text-center">
        <p className="text-sm text-muted-foreground">
          No asset selected. Return to intake to choose an asset and describe the problem.
        </p>
        <Button variant="secondary" onClick={() => navigate('incident')}>
          Back to intake
        </Button>
      </EquipmentOverviewScrollShell>
    );
  }

  const showDataRetrievalAction = !isLoading && !error && resolvedAsset != null;

  return (
    <EquipmentOverviewScrollShell className="max-w-6xl gap-4 p-6">
      {showDataRetrievalAction && (
        <StreamingActionBar
          text={EQUIPMENT_OVERVIEW_INSTRUCTION}
          className="shrink-0 pb-5"
        >
          <StartDataRetrievalButton />
        </StreamingActionBar>
      )}

      <InvestigationStartingPointBlock
        asset={selectedAsset}
        problemDescription={problemDescription}
        notification={startingPoint?.notification}
      />

      {isLoading && (
        <div className="flex items-center gap-3 py-12 text-sm text-muted-foreground">
          <Loader size={16} />
          Loading asset details…
        </div>
      )}

      {!isLoading && error && (
        <div className="flex flex-col gap-3 rounded-lg border border-destructive/30 bg-destructive/10 p-5">
          <div className="flex items-start gap-3">
            <IconAlertCircle className="mt-0.5 h-5 w-5 shrink-0 text-destructive" aria-hidden />
            <div>
              <p className="text-sm font-medium text-destructive">Could not load asset details</p>
              <p className="mt-1 text-xs text-muted-foreground">{error.message}</p>
            </div>
          </div>
          <Button
            variant="secondary"
            className="self-start"
            onClick={() => void refetch()}
            disabled={isFetching}
          >
            <IconRefresh className="mr-2 h-4 w-4" aria-hidden />
            Retry
          </Button>
        </div>
      )}

      {!isLoading && !error && resolvedAsset && (
        <div className="grid grid-cols-1 gap-5 lg:grid-cols-[2fr_5fr]">
          <div>
            <AssetPropertyList asset={resolvedAsset} />
          </div>
          <div>
            <ISO14224Panels isoClassHint={isoClassHint} />
          </div>
        </div>
      )}
    </EquipmentOverviewScrollShell>
  );
}

function EquipmentOverviewScrollShell({
  children,
  className,
}: {
  children: ReactNode;
  className?: string;
}) {
  return (
    <div
      className="flex min-h-0 flex-1 flex-col overflow-y-auto"
      data-testid="equipment-overview-scroll-region"
    >
      <div className={cn('mx-auto flex w-full flex-col', className)}>{children}</div>
    </div>
  );
}
