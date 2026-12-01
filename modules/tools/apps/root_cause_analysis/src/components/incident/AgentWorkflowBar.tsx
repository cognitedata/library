import { Button } from '@cognite/aura/components/button';
import {
  IconBrain,
  IconCalculator,
  IconCheck,
  IconDatabase,
  IconFileText,
  IconRefresh,
} from '@tabler/icons-react';
import { useCallback, useEffect, useState, type ComponentType } from 'react';

import { InvestigationProgressConfirmDialog } from '@/components/investigation/InvestigationProgressConfirmDialog';
import { useNavigation } from '@/hooks/useNavigation';
import { cn } from '@/lib/utils';
import {
  getMaxReachableWorkflowBarIndex,
  getWorkflowBarStepIndex,
  hasInvestigationRcaDraft,
} from '@/services/investigationNavigation';
import type { Page } from '@/types/navigation';

interface WorkflowStep {
  id: string;
  label: string;
  page: Page;
  icon: ComponentType<{ className?: string }>;
}

const INVESTIGATION_STEPS: WorkflowStep[] = [
  {
    id: 'equipment',
    label: 'Equipment Overview',
    page: 'equipment-overview',
    icon: IconCalculator,
  },
  {
    id: 'data',
    label: 'Data Retrieval',
    page: 'data-retrieval',
    icon: IconDatabase,
  },
  {
    id: 'rca',
    label: 'RCA Analysis',
    page: 'analysis-rca',
    icon: IconBrain,
  },
  {
    id: 'report',
    label: 'Report Export',
    page: 'report-generation',
    icon: IconFileText,
  },
];

const CHEVRON_SLANT = 14;

function chevronClipPath(isFirst: boolean, isLast: boolean): string | undefined {
  if (isFirst && isLast) return undefined;
  if (isFirst) {
    return `polygon(0 0, calc(100% - ${CHEVRON_SLANT}px) 0, 100% 50%, calc(100% - ${CHEVRON_SLANT}px) 100%, 0 100%)`;
  }
  if (isLast) {
    return `polygon(0 0, 100% 0, 100% 100%, 0 100%, ${CHEVRON_SLANT}px 50%)`;
  }
  return `polygon(0 0, calc(100% - ${CHEVRON_SLANT}px) 0, 100% 50%, calc(100% - ${CHEVRON_SLANT}px) 100%, 0 100%, ${CHEVRON_SLANT}px 50%)`;
}

export function AgentWorkflowBar() {
  const {
    currentPage,
    navigate,
    activeFlow,
    resetFlow,
    activeSessionKey,
    investigationEvidenceCache,
    rcaCache,
    fetchStoredSession,
    loadEvidenceFromStore,
    loadRcaFromStore,
  } = useNavigation();

  const sessionKey = activeSessionKey;
  const memoryEvidence = sessionKey ? investigationEvidenceCache[sessionKey] : undefined;
  const memoryRca = sessionKey ? rcaCache[sessionKey] : undefined;
  const memoryRcaText = memoryRca?.trim() ?? '';

  const shouldTrackStoredSession = activeFlow === 'investigation' && sessionKey != null;

  const [sessionLookup, setSessionLookup] = useState<{
    sessionKey: string;
    hasStoredEvidence: boolean;
    hasStoredRca: boolean;
    resolved: boolean;
  } | null>(null);
  const [isResetDialogOpen, setIsResetDialogOpen] = useState(false);

  useEffect(() => {
    if (!shouldTrackStoredSession || !sessionKey) {
      return;
    }

    let cancelled = false;

    void fetchStoredSession().then((session) => {
      if (cancelled) return;
      setSessionLookup({
        sessionKey,
        hasStoredEvidence: session?.evidence != null,
        hasStoredRca: Boolean(session?.rca?.text?.trim()),
        resolved: true,
      });
    });

    return () => {
      cancelled = true;
    };
  }, [shouldTrackStoredSession, sessionKey, fetchStoredSession]);

  const storedSessionLookup =
    sessionLookup?.sessionKey === sessionKey ? sessionLookup : null;

  const storedLayersResolved =
    !shouldTrackStoredSession ||
    storedSessionLookup?.resolved === true ||
    memoryEvidence != null ||
    memoryRcaText.length > 0;

  const hasStoredEvidence =
    shouldTrackStoredSession &&
    storedSessionLookup?.resolved === true &&
    storedSessionLookup.hasStoredEvidence;

  const hasStoredRca =
    shouldTrackStoredSession &&
    storedSessionLookup?.resolved === true &&
    storedSessionLookup.hasStoredRca;

  const hasEvidence = memoryEvidence != null || Boolean(hasStoredEvidence);
  const hasRca = hasInvestigationRcaDraft(sessionKey, rcaCache, Boolean(hasStoredRca));

  const currentStepIndex = getWorkflowBarStepIndex(currentPage);
  const maxReachableIndex = getMaxReachableWorkflowBarIndex(
    currentStepIndex,
    hasEvidence,
    hasRca,
  );
  const progressValue = maxReachableIndex + 1;
  const progressPercent = ((maxReachableIndex + 1) / INVESTIGATION_STEPS.length) * 100;

  const handleStepClick = useCallback(
    async (step: WorkflowStep, targetIndex: number) => {
      if (targetIndex > maxReachableIndex) return;

      const isForwardJump =
        currentStepIndex >= 0 ? targetIndex > currentStepIndex : targetIndex > 0;

      if (isForwardJump) {
        if (targetIndex >= 1 && hasStoredEvidence && memoryEvidence == null) {
          await loadEvidenceFromStore();
        }
        if (targetIndex >= 2 && hasStoredRca && memoryRca == null) {
          await loadRcaFromStore();
        }
      }

      navigate(step.page);
    },
    [
      currentStepIndex,
      hasStoredEvidence,
      hasStoredRca,
      loadEvidenceFromStore,
      loadRcaFromStore,
      maxReachableIndex,
      memoryEvidence,
      memoryRca,
      navigate,
    ],
  );

  if (activeFlow !== 'investigation') {
    return null;
  }

  return (
    <nav
      aria-label="Investigation workflow"
      className="relative w-full shrink-0 border-b border-border bg-background"
    >
      <span className="sr-only">
        Step {progressValue} of {INVESTIGATION_STEPS.length}
      </span>
      <div
        data-testid="workflow-bar-container"
        className="w-full px-6 pt-2"
      >
        <div className="flex items-stretch gap-2">
          <ol className="flex min-w-0 flex-1 list-none items-stretch p-0">
            {INVESTIGATION_STEPS.map((step, index) => {
            const isComplete = index < maxReachableIndex;
            const isCurrent = currentStepIndex === index;
            const isNavigable =
              index <= maxReachableIndex &&
              (storedLayersResolved ||
                (currentStepIndex >= 0 && index <= currentStepIndex));
            const isFirst = index === 0;
            const isLast = index === INVESTIGATION_STEPS.length - 1;
            const Icon = step.icon;

            const isReachable = isNavigable && !isCurrent;
            const isUnreachable = !isNavigable;

              return (
                <li
                  key={step.id}
                  className={cn('relative min-w-0 flex-1', !isFirst && '-ml-1')}
                  style={{
                    zIndex: INVESTIGATION_STEPS.length - index,
                    filter: 'drop-shadow(0 0 0.75px rgba(0,0,0,0.3))',
                  }}
                >
                  <button
                    type="button"
                    disabled={!isNavigable}
                    data-unreachable={isUnreachable ? '' : undefined}
                    aria-current={isCurrent ? 'step' : undefined}
                    onClick={() => {
                      if (isNavigable) {
                        void handleStepClick(step, index);
                      }
                    }}
                    className={cn(
                      'relative flex h-full w-full items-center gap-2.5 py-2 transition-colors',
                      isFirst ? 'pl-4' : 'pl-7',
                      isLast ? 'pr-4' : 'pr-6',
                      isNavigable && 'cursor-pointer',
                      isUnreachable &&
                        'cursor-default bg-(--workflow-step-unreachable-background,var(--muted-background)) text-(--workflow-step-unreachable-foreground,var(--muted-foreground)) disabled:opacity-100',
                      isCurrent && 'bg-(--workflow-step-current-background) shadow-sm',
                      isReachable && 'bg-secondary-background',
                      isReachable && 'hover:bg-secondary-background-hover',
                    )}
                    style={{ clipPath: chevronClipPath(isFirst, isLast) }}
                  >
                    <span className="relative flex min-w-0 flex-1 items-center gap-2.5">
                      {isComplete && !isCurrent ? (
                        <div className="flex size-8 shrink-0 items-center justify-center rounded-full bg-active-background">
                          <IconCheck
                            className="size-4 text-foreground-on-active"
                            stroke={2.5}
                            aria-hidden
                          />
                        </div>
                      ) : isCurrent ? (
                        <div className="flex size-8 shrink-0 items-center justify-center rounded-full bg-primary-background">
                          <span className="text-sm font-bold text-foreground-on-primary">
                            {index + 1}
                          </span>
                        </div>
                      ) : (
                        <div
                          className={cn(
                            'flex size-8 shrink-0 items-center justify-center rounded-full border-2 border-current',
                            isReachable ? 'text-foreground' : 'text-inherit',
                          )}
                        >
                          <span className="text-sm font-semibold">{index + 1}</span>
                        </div>
                      )}

                      <div className="flex min-w-0 items-center gap-1.5">
                        <Icon
                          className={cn(
                            'size-5 shrink-0',
                            isCurrent && 'text-primary-background',
                            isReachable && isComplete && 'text-active-background',
                            isReachable && !isComplete && 'text-primary-background',
                            isUnreachable && 'text-inherit',
                          )}
                          aria-hidden
                        />
                        <span
                          className={cn(
                            'truncate text-sm font-medium',
                            isCurrent && 'font-semibold text-foreground',
                            isReachable && 'text-foreground',
                            isUnreachable && 'text-inherit',
                          )}
                        >
                          {step.label}
                        </span>
                      </div>
                    </span>
                  </button>
                </li>
              );
            })}
          </ol>
          <Button
            type="button"
            variant="ghost"
            aria-label="New RCA"
            title="Start a new RCA (discard current RCA)"
            onClick={() => setIsResetDialogOpen(true)}
            className="shrink-0 self-center"
          >
            <IconRefresh className="size-4" aria-hidden />
          </Button>
        </div>
        <div
          className="mt-2 h-0.5 w-full bg-border"
          role="progressbar"
          aria-valuenow={progressValue}
          aria-valuemin={1}
          aria-valuemax={INVESTIGATION_STEPS.length}
          aria-label="Investigation workflow progress"
        >
          <div
            data-testid="workflow-progress"
            className="h-full bg-[linear-gradient(to_right,var(--workflow-progress-start),var(--workflow-progress-end))] transition-all duration-500 ease-out"
            style={{ width: `${progressPercent}%` }}
          />
        </div>
      </div>
      <InvestigationProgressConfirmDialog
        open={isResetDialogOpen}
        onOpenChange={setIsResetDialogOpen}
        onConfirm={() => {
          setIsResetDialogOpen(false);
          resetFlow();
        }}
        title="Start a new RCA?"
        description="This will discard the entire current RCA, including all of its progress and selections. This action cannot be undone."
        confirmLabel="Start New RCA"
      />
    </nav>
  );
}
