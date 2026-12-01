import type { ReactNode } from 'react';
import { useState } from 'react';

import { InvestigationProgressConfirmDialog } from '@/components/investigation/InvestigationProgressConfirmDialog';
import { ColorRampThemePicker } from '@/components/layout/ColorRampThemePicker';
import { branding } from '@/config/branding';
import { useNavigation } from '@/hooks/useNavigation';
import { cn } from '@/lib/utils';
import { hasInvestigationProgress } from '@/services/investigationNavigation';

export function Navigation() {
  const {
    resetFlow,
    currentPage,
    activeSessionKey,
    investigationEvidenceCache,
    rcaCache,
  } = useNavigation();
  const [confirmResetOpen, setConfirmResetOpen] = useState(false);
  const showWorkflowContext = currentPage !== 'landing';

  const needsResetConfirmation = hasInvestigationProgress(
    activeSessionKey,
    investigationEvidenceCache,
    rcaCache,
  );

  const handleHeaderClick = () => {
    if (needsResetConfirmation) {
      setConfirmResetOpen(true);
      return;
    }
    resetFlow();
  };

  const handleConfirmReset = () => {
    setConfirmResetOpen(false);
    resetFlow();
  };

  return (
    <>
      <header className="app-header sticky top-0 z-50 border-b border-[var(--app-header-border)] shadow-sm">
        <div className="flex h-16 items-center justify-between px-6">
          <button
            type="button"
            onClick={handleHeaderClick}
            className="group flex cursor-pointer items-center gap-3"
          >
            {branding.logo.light ? (
              <img
                src={branding.logo.light}
                alt={branding.logo.alt}
                className="h-9 w-auto shrink-0 object-contain brightness-0 invert"
              />
            ) : (
              <div
                className="flex h-10 w-10 items-center justify-center rounded-lg bg-[var(--app-header-foreground)] text-base font-semibold text-[var(--app-header-background)]"
                aria-hidden
              >
                {branding.productName.slice(0, 2).toUpperCase()}
              </div>
            )}
            <div
              className={cn(
                'hidden text-left sm:flex',
                showWorkflowContext ? 'flex-col justify-center' : 'h-9 items-center',
              )}
            >
              <span className="text-base font-semibold leading-none text-[var(--app-header-foreground)] group-hover:text-[var(--app-header-muted-foreground)]">
                {branding.appName}
              </span>
              {showWorkflowContext && (
                <span className="text-sm text-[var(--app-header-muted-foreground)]">
                  {branding.tagline}
                </span>
              )}
            </div>
          </button>
          <ColorRampThemePicker
            triggerClassName="text-[var(--app-header-foreground)] hover:bg-[var(--app-header-hover-background)] hover:text-[var(--app-header-foreground)]"
          />
        </div>
      </header>

      <InvestigationProgressConfirmDialog
        open={confirmResetOpen}
        onOpenChange={setConfirmResetOpen}
        onConfirm={handleConfirmReset}
      />
    </>
  );
}

export function PageShell({
  title,
  description,
  children,
  className,
}: {
  title: string;
  description?: string;
  children?: ReactNode;
  className?: string;
}) {
  return (
    <div className={cn('mx-auto flex w-full max-w-4xl flex-col gap-6 p-6', className)}>
      <div>
        <h1 className="text-3xl font-semibold text-foreground sm:text-4xl">{title}</h1>
        {description && <p className="mt-2 text-sm text-muted-foreground">{description}</p>}
      </div>
      {children}
    </div>
  );
}
