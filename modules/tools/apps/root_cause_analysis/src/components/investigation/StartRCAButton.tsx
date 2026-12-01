import { Button, buttonVariants } from '@cognite/aura/components/button';
import { DropdownMenu, DropdownMenuContent, DropdownMenuItem, DropdownMenuTrigger } from '@cognite/aura/components/dropdown-menu';
import { IconChevronDown, IconRefresh } from '@tabler/icons-react';
import { useEffect, useState } from 'react';

import { useInvestigationSessionKey } from '@/hooks/useInvestigationSessionKey';
import { useNavigation } from '@/hooks/useNavigation';
import { cn } from '@/lib/utils';
import { formatInvestigationCacheAge } from '@/utils/investigationCacheTime';

interface StartRCAButtonProps {
  className?: string;
}

export function StartRCAButton({ className }: StartRCAButtonProps) {
  const { activeFlow, beginRcaAnalysis, fetchStoredSession, rcaCache } = useNavigation();
  const sessionKey = useInvestigationSessionKey();
  const memoryCachedRca = sessionKey ? rcaCache[sessionKey] : undefined;

  const shouldTrackStoredSession = activeFlow === 'investigation' && sessionKey != null;

  const [sessionLookup, setSessionLookup] = useState<{
    sessionKey: string;
    completedAt: string | null;
    resolved: boolean;
  } | null>(null);

  useEffect(() => {
    if (!shouldTrackStoredSession || !sessionKey) {
      return;
    }

    let cancelled = false;

    void fetchStoredSession().then((session) => {
      if (cancelled) return;
      setSessionLookup({
        sessionKey,
        completedAt: session?.rca?.completedAt ?? null,
        resolved: true,
      });
    });

    return () => {
      cancelled = true;
    };
  }, [shouldTrackStoredSession, sessionKey, fetchStoredSession]);

  const storedRcaCompletedAt =
    shouldTrackStoredSession &&
    sessionLookup?.sessionKey === sessionKey &&
    sessionLookup.resolved
      ? sessionLookup.completedAt
      : null;

  const isCheckingStore =
    shouldTrackStoredSession && !memoryCachedRca && sessionLookup?.sessionKey !== sessionKey;

  const handleRunFresh = () => {
    beginRcaAnalysis('run-fresh');
  };

  const handleUseCached = () => {
    beginRcaAnalysis('use-cached');
  };

  const hasCachedRca = memoryCachedRca != null || storedRcaCompletedAt != null;

  const showCachedMenu =
    activeFlow === 'investigation' && !isCheckingStore && hasCachedRca;

  const cacheAgeIso =
    storedRcaCompletedAt ?? (memoryCachedRca ? new Date().toISOString() : null);

  const primaryButtonClass = cn(
    buttonVariants({ variant: 'default' }),
    'shadow-sm shrink-0',
    showCachedMenu && 'rounded-r-none',
    className,
  );

  const dropdownTriggerClass = cn(
    buttonVariants({ variant: 'default' }),
    'rounded-l-none rounded-r-lg border-l border-white/25 px-3 shadow-sm',
  );

  if (!showCachedMenu) {
    return (
      <Button
        type="button"
        onClick={handleRunFresh}
        disabled={isCheckingStore}
        className={primaryButtonClass}
      >
        {isCheckingStore ? 'Checking for saved data…' : 'Continue to RCA analysis →'}
      </Button>
    );
  }

  return (
    <div className={cn('inline-flex shrink-0 items-stretch', className)}>
      <Button type="button" onClick={handleUseCached} className={primaryButtonClass}>
        Continue to RCA analysis →
      </Button>
      <DropdownMenu>
        <DropdownMenuTrigger aria-label="RCA analysis options" className={dropdownTriggerClass}>
          <IconChevronDown className="h-4 w-4" aria-hidden />
        </DropdownMenuTrigger>
        <DropdownMenuContent align="end" className="min-w-[240px]">
          <DropdownMenuItem onClick={handleRunFresh}>
            <IconRefresh className="h-4 w-4 text-muted-foreground" aria-hidden />
            Re-run RCA analysis
            {cacheAgeIso && (
              <span className="ml-auto text-xs text-muted-foreground">
                {formatInvestigationCacheAge(cacheAgeIso)}
              </span>
            )}
          </DropdownMenuItem>
        </DropdownMenuContent>
      </DropdownMenu>
    </div>
  );
}
