import { useCogniteSdk } from "@cognite/app-sdk/react";
import { createContext, useContext, useEffect, useMemo, useState } from "react";

import { resolveAppConfig } from "@/app-config/load";
import type { InstanceRef } from "@/services/dataRetrievalTypes";
import { cdfTaskRunner } from "@/shared/utils/semaphore";
import {
	buildAggregatedDatapointsRequest,
	type ChartDatapoint,
	type ChartInputDatapoint,
	extractDatapointsSeries,
	formatChartDate,
	getLastDaysRange,
	parseChartDatapoints,
} from "@/utils/timeSeriesDatapoints";

const defaultDependencies = {
	useCogniteSdk,
};

export type TimeSeriesEvidencePreviewViewModelContextType =
	typeof defaultDependencies;

export const TimeSeriesEvidencePreviewViewModelContext =
	createContext<TimeSeriesEvidencePreviewViewModelContextType>(
		defaultDependencies
	);

interface TimeSeriesPreviewRange {
	start: Date;
	end: Date;
	anchoredToLatest: boolean;
}

export interface TimeSeriesEvidencePreviewViewModel {
	points: ChartDatapoint[];
	range: TimeSeriesPreviewRange | null;
	unit: string | null;
	error: string | null;
	emptyMessage: string;
	loading: boolean;
	path: string;
	latest: number | undefined;
	previewDays: number;
}

export function useTimeSeriesEvidencePreviewViewModel(
	timeSeries: InstanceRef
): TimeSeriesEvidencePreviewViewModel {
	const { useCogniteSdk: useSdk } = useContext(
		TimeSeriesEvidencePreviewViewModelContext
	);
	const sdk = useSdk();
	const previewDays = resolveAppConfig().limits.timeSeriesPreviewDays;
	const [points, setPoints] = useState<ChartDatapoint[]>([]);
	const [range, setRange] = useState<TimeSeriesPreviewRange | null>(null);
	const [unit, setUnit] = useState<string | null>(null);
	const [error, setError] = useState<string | null>(null);
	const [emptyMessage, setEmptyMessage] = useState(
		"No recent datapoints available."
	);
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
				const datapoints = await cdfTaskRunner.schedule(() =>
					sdk.datapoints.retrieve(
						buildAggregatedDatapointsRequest(instanceId, start, end)
					)
				);
				const series = extractDatapointsSeries(datapoints);
				return {
					points: parseChartDatapoints(series?.datapoints ?? []),
					unit: series?.unit ?? null,
				};
			};

			try {
				const items = await cdfTaskRunner.schedule(() =>
					sdk.timeseries.retrieve([{ instanceId }], {
						ignoreUnknownIds: true,
					})
				);
				const ts = items[0];
				if (!ts) {
					if (!cancelled) setError("Time series not found in CDF.");
					return;
				}

				let resolvedUnit = ts.unit ?? null;
				const recentRange = getLastDaysRange(previewDays);
				const recent = await fetchAggregated(
					recentRange.start,
					recentRange.end
				);
				if (recent.unit) resolvedUnit = recent.unit;

				if (recent.points.length >= 2) {
					if (!cancelled) {
						setUnit(resolvedUnit);
						setPoints(recent.points);
						setRange({ ...recentRange, anchoredToLatest: false });
					}
					return;
				}

				const latestResult = await cdfTaskRunner.schedule(() =>
					sdk.datapoints.retrieveLatest([{ instanceId }], {
						ignoreUnknownIds: true,
					})
				);
				const latestSeries = latestResult[0];
				const latestPoint = parseChartDatapoints(
					(latestSeries?.datapoints ?? []) as ChartInputDatapoint[]
				)[0];
				if (latestSeries?.unit) resolvedUnit = latestSeries.unit;

				if (!latestPoint) {
					if (!cancelled) {
						setUnit(resolvedUnit);
						setEmptyMessage("No recent datapoints available.");
					}
					return;
				}

				const historicalRange = getLastDaysRange(
					previewDays,
					new Date(latestPoint.timestamp)
				);
				const historical = await fetchAggregated(
					historicalRange.start,
					historicalRange.end
				);
				if (historical.unit) resolvedUnit = historical.unit;

				if (!cancelled) {
					setUnit(resolvedUnit);
					if (historical.points.length >= 2) {
						setPoints(historical.points);
						setRange({ ...historicalRange, anchoredToLatest: true });
					} else {
						setEmptyMessage(
							`No datapoints in the last ${previewDays} days. Latest data was ${formatChartDate(new Date(latestPoint.timestamp))}.`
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
	}, [previewDays, sdk, timeSeries.externalId, timeSeries.space]);

	const path = useMemo(() => {
		if (points.length < 2) return "";
		const width = 480;
		const height = 160;
		const min = Math.min(...points.map((p) => p.value));
		const max = Math.max(...points.map((p) => p.value));
		const valueRange = max - min || 1;

		return points
			.map((point, index) => {
				const x = (index / (points.length - 1)) * width;
				const y = height - ((point.value - min) / valueRange) * height;
				return `${index === 0 ? "M" : "L"}${x.toFixed(1)},${y.toFixed(1)}`;
			})
			.join(" ");
	}, [points]);

	const latest = points[points.length - 1]?.value;

	return {
		points,
		range,
		unit,
		error,
		emptyMessage,
		loading,
		path,
		latest,
		previewDays,
	};
}
