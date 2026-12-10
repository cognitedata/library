import { Skeleton } from '@cognite/aura/components/skeleton';

import { interpolate } from '../../i18n/interpolate';
import { sectionHeadingClassName } from '../shell/sectionHeading';

import type { LastRunView } from './lastRuns';
import { useLastRunsViewModel, type LastRunsViewModel } from './useLastRunsViewModel';

/**
 * When each result on the dashboard was measured, for everyone who can open it. A run can measure some of the checks
 * only, so the dimensions and the configured links each come from their own run.
 */
export function LastRunsPanel() {
  const vm = useLastRunsViewModel();
  const { t } = vm;
  return (
    <section aria-label={t('lastRuns.title')} className="space-y-4" data-testid="last-runs">
      <header>
        <h2 className={`${sectionHeadingClassName} mb-2`}>{t('lastRuns.title')}</h2>
        <p className="text-xs text-muted-foreground">{t('lastRuns.hint')}</p>
      </header>
      {vm.readState.isError ? (
        <p className="text-sm text-muted-foreground" data-testid="last-runs-error">
          {t('lastRuns.error')}
        </p>
      ) : vm.readState.isLoading ? (
        <div className="space-y-2" data-testid="last-runs-loading">
          <Skeleton className="h-24 w-full" />
          <Skeleton className="h-16 w-full" />
        </div>
      ) : (
        <LastRunsBody vm={vm} />
      )}
      <p className="text-xs text-muted-foreground" data-testid="last-runs-daily">
        {t('lastRuns.daily')}
      </p>
    </section>
  );
}

function LastRunsBody({ vm }: { vm: LastRunsViewModel }) {
  const { t } = vm;
  return (
    <>
      <div className="space-y-1">
        <h3 className="text-sm font-medium text-foreground">{t('lastRuns.dimensions.title')}</h3>
        <ul className="divide-y divide-border rounded-md border border-border">
          {vm.lastRuns.dimensions.map((dimension) => (
            <li
              key={dimension.id}
              className="flex items-center justify-between gap-4 px-3 py-2 text-sm"
              data-testid={`last-run-dimension-${dimension.id}`}
            >
              <span>{t(`dimension.${dimension.id}`)}</span>
              <span className="text-muted-foreground">
                {dimension.measuredAt === null
                  ? t('lastRuns.notMeasured')
                  : `${vm.formatTime(dimension.measuredAt)} · ${vm.describeRules(dimension.rules)}`}
              </span>
            </li>
          ))}
        </ul>
      </div>
      <ConfiguredRuns vm={vm} />
    </>
  );
}

function ConfiguredRuns({ vm }: { vm: LastRunsViewModel }) {
  const { t } = vm;
  const { latestAt, current, older } = vm.lastRuns.configured;
  return (
    <div className="space-y-2" data-testid="last-runs-configured">
      <h3 className="text-sm font-medium text-foreground">{t('lastRuns.configured.title')}</h3>
      {latestAt === null ? (
        <p className="text-sm text-muted-foreground">{t('lastRuns.configured.empty')}</p>
      ) : (
        <>
          <p className="text-xs text-muted-foreground">
            {interpolate(t('lastRuns.configured.latest'), { date: vm.formatTime(latestAt) })}
            {' · '}
            {vm.describeRules(vm.lastRuns.configured.rules)}
          </p>
          {current.map((view) => (
            <ViewBlock key={`${view.model}/${view.view}`} view={view} vm={vm} />
          ))}
        </>
      )}
      {older.length === 0 ? null : (
        <details className="rounded-md border border-border px-3 py-2" data-testid="last-runs-older">
          <summary className="cursor-pointer text-sm">
            {interpolate(t('lastRuns.older.title'), { count: String(older.reduce((total, view) => total + view.links.length, 0)) })}
          </summary>
          <p className="mt-2 text-xs text-muted-foreground">{t('lastRuns.older.note')}</p>
          <div className="mt-2 space-y-2">
            {older.map((view) => (
              <ViewBlock key={`${view.model}/${view.view}`} view={view} vm={vm} />
            ))}
          </div>
        </details>
      )}
    </div>
  );
}

function ViewBlock({ view, vm }: { view: LastRunView; vm: LastRunsViewModel }) {
  return (
    <div className="rounded-md border border-border px-3 py-2" data-testid={`last-run-view-${view.model}/${view.view}`}>
      <p className="text-sm font-medium">{view.view}</p>
      <p className="text-xs text-muted-foreground">{view.model}</p>
      <ul className="mt-1 space-y-0.5">
        {view.links.map((link) => (
          <li key={link.property} className="flex items-center justify-between gap-4 text-sm">
            <span>{link.property}</span>
            <span className="text-muted-foreground">{vm.formatTime(link.measuredAt)}</span>
          </li>
        ))}
      </ul>
    </div>
  );
}
