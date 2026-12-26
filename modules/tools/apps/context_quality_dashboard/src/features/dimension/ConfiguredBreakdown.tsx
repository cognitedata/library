import { Button } from '@cognite/aura/components/button';
import { useState } from 'react';

import { interpolate } from '../../i18n/interpolate';
import type { ConfiguredBreakdownBucketDto, ConfiguredBreakdownDto, ConfiguredMetricKey, SliceFilters } from '../../types';
import { DimensionPopulationBar } from '../overview/DimensionPopulationBar';
import { FilterDropdownTile } from '../shell/FilterDropdownTile';

import { useConfiguredBreakdownsViewModel } from './useConfiguredBreakdownsViewModel';

type ConfiguredBreakdownProps = {
  metricKey: ConfiguredMetricKey;
  filters: SliceFilters;
  t: (key: string) => string;
};

/**
 * A configured metric's coverage split by a property its config file names: one bar per value or range. Shows nothing
 * for a metric the file gave no breakdown.
 */
export function ConfiguredBreakdown({ metricKey, filters, t }: ConfiguredBreakdownProps) {
  const { data, isError, refetch } = useConfiguredBreakdownsViewModel(metricKey, filters);
  const [chosen, setChosen] = useState<string | undefined>(undefined);
  if (isError) {
    return (
      <section aria-label={`${metricKey.property} ${t('configuredBreakdown.title')}`} className="space-y-2">
        <p role="alert" className="text-sm text-destructive">
          {t('configuredBreakdown.error')}
        </p>
        <Button type="secondary" onClick={() => void refetch()}>
          {t('configuredBreakdown.retry')}
        </Button>
      </section>
    );
  }
  if (data === undefined || data.length === 0) {
    return null;
  }
  const shown: ConfiguredBreakdownDto = data.find((item) => item.by === chosen) ?? data[0] ?? { key: metricKey, by: '', buckets: [] };
  return (
    <section aria-label={`${metricKey.property} ${t('configuredBreakdown.title')}`} className="space-y-3">
      <div className="flex items-center gap-3">
        <h3 className="text-sm font-medium">
          {interpolate(t('configuredBreakdown.metric'), { property: metricKey.property })}
        </h3>
        <FilterDropdownTile
          label={t('configuredBreakdown.title')}
          value={shown.by}
          displayValue={shown.by}
          onValueChange={setChosen}
          triggerWidthClass="w-72 max-w-none shrink-0"
          truncateDisplayValue={false}
          items={data.map((item) => ({ value: item.by, label: item.by }))}
        />
      </div>
      {shown.buckets.length === 0 ? (
        <p className="text-sm text-muted-foreground">{t('configuredBreakdown.none')}</p>
      ) : (
        <ul className="space-y-2">
          {shown.buckets.map((bucket) => (
            <li key={bucket.id} className="space-y-1">
              <div className="flex justify-between gap-3 text-sm">
                <span className="truncate">{bucket.label}</span>
                <span className="shrink-0 text-muted-foreground">
                  {bucketText(bucket, t)}
                </span>
              </div>
              <DimensionPopulationBar
                contextualised={bucket.linkedCount}
                remaining={bucket.totalCount - bucket.linkedCount}
                ariaLabel={`${bucket.label}: ${bucket.linkedCount} / ${bucket.totalCount}`}
                size="sm"
              />
            </li>
          ))}
        </ul>
      )}
    </section>
  );
}

function bucketText(bucket: ConfiguredBreakdownBucketDto, t: (key: string) => string): string {
  const counts = interpolate(t('configuredBreakdown.counts'), {
    linked: String(bucket.linkedCount),
    total: String(bucket.totalCount),
  });
  return bucket.coveragePercent === null
    ? counts
    : `${interpolate(t('configuredBreakdown.coverage'), { percent: String(Math.round(bucket.coveragePercent)) })} · ${counts}`;
}
