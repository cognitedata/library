import { useCogniteSdk } from "@cognite/app-sdk/react";
import { useQuery } from "@tanstack/react-query";
import { createContext, useContext, useMemo } from "react";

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

const DEFAULT_EMPTY_MESSAGE = "No recent datapoints available.";
const EMPTY_POINTS: ChartDatapoint[] = [];

interface TimeSeriesPreviewData {
	points: ChartDatapoint[];
	range: TimeSeriesPreviewRange | null;
	unit: string | null;
	emptyMessage: string;
}

export function useTimeSeriesEvidencePreviewViewModel(
	timeSeries: InstanceRef
): TimeSeriesEvidencePreviewViewModel {
	const { useCogniteSdk: useSdk } = useContext(
		TimeSeriesEvidencePreviewViewModelContext
	);
	const sdk = useSdk();
	const previewDays = resolveAppConfig().limits.timeSeriesPreviewDays;

	const query = useQuery<TimeSeriesPreviewData>({
		queryKey: [
			"timeSeriesEvidencePreview",
			timeSeries.space,
			timeSeries.externalId,
			previewDays,
		],
		enabled: Boolean(sdk),
		retry: false,
		queryFn: async () => {
			if (!sdk) {
				throw new Error("Cognite SDK is not available.");
			}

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

			const items = await cdfTaskRunner.schedule(() =>
				sdk.timeseries.retrieve([{ instanceId }], {
					ignoreUnknownIds: true,
				})
			);
			const ts = items[0];
			if (!ts) {
				throw new Error("Time series not found in CDF.");
			}

			let resolvedUnit = ts.unit ?? null;
			const recentRange = getLastDaysRange(previewDays);
			const recent = await fetchAggregated(recentRange.start, recentRange.end);
			if (recent.unit) resolvedUnit = recent.unit;

			if (recent.points.length >= 2) {
				return {
					points: recent.points,
					range: { ...recentRange, anchoredToLatest: false },
					unit: resolvedUnit,
					emptyMessage: DEFAULT_EMPTY_MESSAGE,
				};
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
				return {
					points: EMPTY_POINTS,
					range: null,
					unit: resolvedUnit,
					emptyMessage: DEFAULT_EMPTY_MESSAGE,
				};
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

			if (historical.points.length >= 2) {
				return {
					points: historical.points,
					range: { ...historicalRange, anchoredToLatest: true },
					unit: resolvedUnit,
					emptyMessage: DEFAULT_EMPTY_MESSAGE,
				};
			}

			return {
				points: EMPTY_POINTS,
				range: null,
				unit: resolvedUnit,
				emptyMessage: `No datapoints in the last ${previewDays} days. Latest data was ${formatChartDate(new Date(latestPoint.timestamp))}.`,
			};
		},
	});

	const points = query.data?.points ?? EMPTY_POINTS;
	const range = query.data?.range ?? null;
	const unit = query.data?.unit ?? null;
	const error = query.error
		? query.error instanceof Error
			? query.error.message
			: String(query.error)
		: null;
	const emptyMessage = query.data?.emptyMessage ?? DEFAULT_EMPTY_MESSAGE;
	const loading = query.isPending;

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
