import { Button, buttonVariants } from '@cognite/aura/components/button';
import { DropdownMenu, DropdownMenuContent, DropdownMenuItem, DropdownMenuTrigger } from '@cognite/aura/components/dropdown-menu';
import { IconArrowRight, IconChevronDown, IconRefresh } from '@tabler/icons-react';
import { useEffect, useState } from 'react';

import { useInvestigationSessionKey } from '@/hooks/useInvestigationSessionKey';
import { useNavigation } from '@/hooks/useNavigation';
import { cn } from '@/lib/utils';
import { formatInvestigationCacheAge } from '@/utils/investigationCacheTime';

interface StartDataRetrievalButtonProps {
  className?: string;
}

export function StartDataRetrievalButton({ className }: StartDataRetrievalButtonProps) {
  const {
    activeFlow,
    beginDataRetrieval,
    fetchStoredSession,
    investigationEvidenceCache,
  } = useNavigation();
  const sessionKey = useInvestigationSessionKey();
  const memoryCached = sessionKey ? investigationEvidenceCache[sessionKey] : undefined;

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
        completedAt: session?.evidence?.completedAt ?? null,
        resolved: true,
      });
    });

    return () => {
      cancelled = true;
    };
  }, [shouldTrackStoredSession, sessionKey, fetchStoredSession]);

  const storedEvidenceCompletedAt =
    shouldTrackStoredSession &&
    sessionLookup?.sessionKey === sessionKey &&
    sessionLookup.resolved
      ? sessionLookup.completedAt
      : null;

  const isCheckingStore =
    shouldTrackStoredSession && !memoryCached && sessionLookup?.sessionKey !== sessionKey;

  const handleRunFresh = () => {
    beginDataRetrieval('run-fresh');
  };

  const handleUseCached = () => {
    beginDataRetrieval('use-cached');
  };

  const hasCachedEvidence = memoryCached != null || storedEvidenceCompletedAt != null;

  const showCachedMenu =
    activeFlow === 'investigation' && !isCheckingStore && hasCachedEvidence;

  const cacheAgeIso =
    storedEvidenceCompletedAt ?? (memoryCached ? new Date().toISOString() : null);

  const primaryButtonClass = cn(
    buttonVariants({ variant: 'default' }),
    'shadow-sm px-10 py-4 text-base font-semibold gap-3 shrink-0',
    showCachedMenu && 'rounded-r-none',
    className,
  );

  const dropdownTriggerClass = cn(
    buttonVariants({ variant: 'default' }),
    'rounded-l-none rounded-r-lg border-l border-white/25 px-3 py-4 shadow-sm',
  );

  if (!showCachedMenu) {
    return (
      <Button
        type="button"
        onClick={handleRunFresh}
        disabled={isCheckingStore}
        className={primaryButtonClass}
      >
        {isCheckingStore ? 'Checking for saved data…' : 'Start data retrieval'}
        {!isCheckingStore && <IconArrowRight className="h-5 w-5" aria-hidden />}
      </Button>
    );
  }

  return (
    <div className={cn('inline-flex shrink-0 items-stretch', className)}>
      <Button type="button" onClick={handleUseCached} className={primaryButtonClass}>
        Continue to data retrieval
        <IconArrowRight className="h-5 w-5" aria-hidden />
      </Button>
      <DropdownMenu>
        <DropdownMenuTrigger
          aria-label="Data retrieval options"
          className={dropdownTriggerClass}
        >
          <IconChevronDown className="h-4 w-4" aria-hidden />
        </DropdownMenuTrigger>
        <DropdownMenuContent align="end" className="min-w-[240px]">
          <DropdownMenuItem onClick={handleRunFresh}>
            <IconRefresh className="h-4 w-4 text-muted-foreground" aria-hidden />
            Run fresh data retrieval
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
