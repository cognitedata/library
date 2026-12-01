import { useCogniteSdk } from '@cognite/app-sdk/react';
import { Loader } from '@cognite/aura/components/loader';
import { useEffect, useMemo, useState } from 'react';

import type { InstanceRef } from '@/services/dataRetrievalTypes';
import {
  buildAggregatedDatapointsRequest,
  extractDatapointsSeries,
  formatChartDate,
  formatChartDateRange,
  getLastDaysRange,
  parseChartDatapoints,
  type ChartDatapoint,
  type ChartInputDatapoint,
} from '@/utils/timeSeriesDatapoints';

const PREVIEW_DAYS = 7;

interface PreviewRange {
  start: Date;
  end: Date;
  anchoredToLatest: boolean;
}

function previewKey(timeSeries: InstanceRef): string {
  return `${timeSeries.space}:${timeSeries.externalId}`;
}

export function TimeSeriesEvidencePreview({ timeSeries }: { timeSeries: InstanceRef }) {
  return (
    <TimeSeriesEvidencePreviewContent
      key={previewKey(timeSeries)}
      timeSeries={timeSeries}
    />
  );
}

function TimeSeriesEvidencePreviewContent({ timeSeries }: { timeSeries: InstanceRef }) {
  const sdk = useCogniteSdk();
  const [points, setPoints] = useState<ChartDatapoint[]>([]);
  const [range, setRange] = useState<PreviewRange | null>(null);
  const [unit, setUnit] = useState<string | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [emptyMessage, setEmptyMessage] = useState('No recent datapoints available.');
  const [loading, setLoading] = useState(true);

  useEffect(() => {
    if (!sdk) return;

    let cancelled = false;

    void (async () => {
      const instanceId = {
        space: timeSeries.space,
        externalId: timeSeries.externalId,
      };

      const fetchAggregated = async (start: Date, end: Date) => {
        const datapoints = await sdk.datapoints.retrieve(
          buildAggregatedDatapointsRequest(instanceId, start, end),
        );
        const series = extractDatapointsSeries(datapoints);
        return {
          points: parseChartDatapoints(series?.datapoints ?? []),
          unit: series?.unit ?? null,
        };
      };

      try {
        const items = await sdk.timeseries.retrieve(
          [{ instanceId }],
          { ignoreUnknownIds: true },
        );
        const ts = items[0];
        if (!ts) {
          if (!cancelled) setError('Time series not found in CDF.');
          return;
        }

        let resolvedUnit = ts.unit ?? null;
        const recentRange = getLastDaysRange(PREVIEW_DAYS);
        const recent = await fetchAggregated(recentRange.start, recentRange.end);
        if (recent.unit) resolvedUnit = recent.unit;

        if (recent.points.length >= 2) {
          if (!cancelled) {
            setUnit(resolvedUnit);
            setPoints(recent.points);
            setRange({ ...recentRange, anchoredToLatest: false });
          }
          return;
        }

        const latestResult = await sdk.datapoints.retrieveLatest(
          [{ instanceId }],
          { ignoreUnknownIds: true },
        );
        const latestSeries = latestResult[0];
        const latestPoint = parseChartDatapoints(
          (latestSeries?.datapoints ?? []) as ChartInputDatapoint[],
        )[0];
        if (latestSeries?.unit) resolvedUnit = latestSeries.unit;

        if (!latestPoint) {
          if (!cancelled) {
            setUnit(resolvedUnit);
            setEmptyMessage('No recent datapoints available.');
          }
          return;
        }

        const historicalRange = getLastDaysRange(PREVIEW_DAYS, new Date(latestPoint.timestamp));
        const historical = await fetchAggregated(historicalRange.start, historicalRange.end);
        if (historical.unit) resolvedUnit = historical.unit;

        if (!cancelled) {
          setUnit(resolvedUnit);
          if (historical.points.length >= 2) {
            setPoints(historical.points);
            setRange({ ...historicalRange, anchoredToLatest: true });
          } else {
            setEmptyMessage(
              `No datapoints in the last ${PREVIEW_DAYS} days. Latest data was ${formatChartDate(new Date(latestPoint.timestamp))}.`,
            );
          }
        }
      } catch (err: unknown) {
        if (!cancelled) {
          setError(err instanceof Error ? err.message : String(err));
        }
      } finally {
        if (!cancelled) setLoading(false);
      }
    })();

    return () => {
      cancelled = true;
    };
  }, [sdk, timeSeries.externalId, timeSeries.space]);

  const path = useMemo(() => {
    if (points.length < 2) return '';
    const width = 480;
    const height = 160;
    const min = Math.min(...points.map((p) => p.value));
    const max = Math.max(...points.map((p) => p.value));
    const valueRange = max - min || 1;

    return points
      .map((point, index) => {
        const x = (index / (points.length - 1)) * width;
        const y = height - ((point.value - min) / valueRange) * height;
        return `${index === 0 ? 'M' : 'L'}${x.toFixed(1)},${y.toFixed(1)}`;
      })
      .join(' ');
  }, [points]);

  if (loading) {
    return (
      <div className="flex items-center gap-2 py-8 text-sm text-muted-foreground">
        <Loader size={16} />
        Loading time series…
      </div>
    );
  }

  if (error) {
    return <p className="py-4 text-sm text-muted-foreground">{error}</p>;
  }

  if (points.length < 2 || !range) {
    return <p className="py-4 text-sm text-muted-foreground">{emptyMessage}</p>;
  }

  const latest = points[points.length - 1]?.value;

  return (
    <div className="space-y-3 py-2">
      <p className="text-sm text-muted-foreground">
        {formatChartDateRange(range.start, range.end)} · {points.length} points
        {unit ? ` · ${unit}` : ''}
        {latest !== undefined ? ` · latest ${latest.toLocaleString()}` : ''}
      </p>
      {range.anchoredToLatest ? (
        <p className="text-xs text-muted-foreground">
          No data in the last {PREVIEW_DAYS} days; showing historical window ending at the latest
          available datapoint.
        </p>
      ) : null}
      <div className="space-y-1">
        <svg
          viewBox="0 0 480 160"
          role="img"
          aria-label="Time series preview"
          className="h-40 w-full rounded-md border border-border bg-muted/20"
        >
          <path d={path} fill="none" stroke="currentColor" strokeWidth="2" className="text-primary" />
        </svg>
        <div className="flex justify-between text-xs text-muted-foreground">
          <span data-testid="chart-range-start">{formatChartDate(range.start)}</span>
          <span data-testid="chart-range-end">{formatChartDate(range.end)}</span>
        </div>
      </div>
    </div>
  );
}
