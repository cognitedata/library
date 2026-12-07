import { Loader } from "@cognite/aura/components/loader";

import { useTimeSeriesEvidencePreviewViewModel } from "@/hooks/useTimeSeriesEvidencePreviewViewModel";
import type { InstanceRef } from "@/services/dataRetrievalTypes";
import {
	formatChartDate,
	formatChartDateRange,
} from "@/utils/timeSeriesDatapoints";

function previewKey(timeSeries: InstanceRef): string {
	return `${timeSeries.space}:${timeSeries.externalId}`;
}

export function TimeSeriesEvidencePreview({
	timeSeries,
}: {
	timeSeries: InstanceRef;
}) {
	return (
		<TimeSeriesEvidencePreviewContent
			key={previewKey(timeSeries)}
			timeSeries={timeSeries}
		/>
	);
}

function TimeSeriesEvidencePreviewContent({
	timeSeries,
}: {
	timeSeries: InstanceRef;
}) {
	const {
		points,
		range,
		unit,
		error,
		emptyMessage,
		loading,
		path,
		latest,
		previewDays,
	} = useTimeSeriesEvidencePreviewViewModel(timeSeries);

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

	return (
		<div className="space-y-3 py-2">
			<p className="text-sm text-muted-foreground">
				{formatChartDateRange(range.start, range.end)} · {points.length} points
				{unit ? ` · ${unit}` : ""}
				{latest !== undefined ? ` · latest ${latest.toLocaleString()}` : ""}
			</p>
			{range.anchoredToLatest ? (
				<p className="text-xs text-muted-foreground">
					No data in the last {previewDays} days; showing historical window
					ending at the latest available datapoint.
				</p>
			) : null}
			<div className="space-y-1">
				<svg
					viewBox="0 0 480 160"
					role="img"
					aria-label="Time series preview"
					className="h-40 w-full rounded-md border border-border bg-muted/20"
				>
					<path
						d={path}
						fill="none"
						stroke="currentColor"
						strokeWidth="2"
						className="text-primary"
					/>
				</svg>
				<div className="flex justify-between text-xs text-muted-foreground">
					<span data-testid="chart-range-start">
						{formatChartDate(range.start)}
					</span>
					<span data-testid="chart-range-end">
						{formatChartDate(range.end)}
					</span>
				</div>
			</div>
		</div>
	);
}
