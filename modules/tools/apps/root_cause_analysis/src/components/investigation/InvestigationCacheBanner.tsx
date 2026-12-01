import { Button } from '@cognite/aura/components/button';
import { IconDatabase } from '@tabler/icons-react';

import { cn } from '@/lib/utils';
import { formatInvestigationCacheAge } from '@/utils/investigationCacheTime';

interface InvestigationCacheBannerProps {
  layerLabel: string;
  savedAt: string | null;
  isChecking: boolean;
  onUseCached: () => void;
  onRunFresh: () => void;
  isApplying?: boolean;
  className?: string;
}

export function InvestigationCacheBanner({
  layerLabel,
  savedAt,
  isChecking,
  onUseCached,
  onRunFresh,
  isApplying = false,
  className,
}: InvestigationCacheBannerProps) {
  if (isChecking) {
    return (
      <div
        className={cn(
          'rounded-lg border border-border bg-muted/30 px-4 py-3 text-sm text-muted-foreground',
          className,
        )}
      >
        Checking for saved data…
      </div>
    );
  }

  if (!savedAt) return null;

  return (
    <div
      className={cn(
        'flex flex-col gap-3 rounded-lg border border-blue-200/60 bg-blue-50/80 px-4 py-3 sm:flex-row sm:items-center sm:justify-between',
        className,
      )}
    >
      <div className="flex items-start gap-2 text-sm text-foreground">
        <IconDatabase className="mt-0.5 h-4 w-4 shrink-0 text-blue-600" aria-hidden />
        <span>
          Saved {layerLabel} found ({formatInvestigationCacheAge(savedAt)}). Use cached data or run
          fresh?
        </span>
      </div>
      <div className="flex shrink-0 items-center gap-2">
        <Button type="button" variant="outline" size="sm" disabled={isApplying} onClick={onRunFresh}>
          Run fresh
        </Button>
        <Button type="button" size="sm" disabled={isApplying} onClick={onUseCached}>
          Use cached
        </Button>
      </div>
    </div>
  );
}
