import { HttpError } from "@cognite/sdk";
import { renderHook, waitFor } from "@testing-library/react";
import type { ComponentType, ReactNode } from "react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import {
	createMockAppConfig,
	createMockAppConfigWithLimits,
} from "@/__mocks__/app-config";
import { installAppConfig } from "@/app-config/load";
import {
	TimeSeriesEvidencePreviewViewModelContext,
	type TimeSeriesEvidencePreviewViewModelContextType,
	useTimeSeriesEvidencePreviewViewModel,
} from "@/hooks/useTimeSeriesEvidencePreviewViewModel";
import { cdfTaskRunner } from "@/shared/utils/semaphore";
import { createMockCogniteClient } from "@/test/createMockCogniteClient";

const LATEST_TIMESTAMP = Date.parse("2024-03-15T10:30:00Z");

describe(useTimeSeriesEvidencePreviewViewModel.name, () => {
	const timeSeries = { space: "test-space", externalId: "ts-pressure-001" };
	let mockTimeseriesRetrieve: ReturnType<
		typeof vi.fn<(...args: never[]) => unknown>
	>;
	let mockDatapointsRetrieve: ReturnType<
		typeof vi.fn<(...args: never[]) => unknown>
	>;
	let mockDatapointsRetrieveLatest: ReturnType<
		typeof vi.fn<(...args: never[]) => unknown>
	>;
	let mockUseCogniteSdk: ReturnType<
		typeof vi.fn<TimeSeriesEvidencePreviewViewModelContextType["useCogniteSdk"]>
	>;
	let wrapper: ComponentType<{ children: ReactNode }>;

	beforeEach(() => {
		mockTimeseriesRetrieve = vi
			.fn()
			.mockResolvedValue([{ id: 1, unit: "bar" }]);
		mockDatapointsRetrieve = vi.fn().mockResolvedValue([
			{
				unit: "bar",
				datapoints: [
					{ timestamp: 1, average: 10 },
					{ timestamp: 2, average: 12 },
				],
			},
		]);
		mockDatapointsRetrieveLatest = vi.fn().mockResolvedValue([
			{
				unit: "bar",
				datapoints: [{ timestamp: LATEST_TIMESTAMP, value: 99 }],
			},
		]);

		const mockSdk = createMockCogniteClient({
			timeseries: { retrieve: mockTimeseriesRetrieve },
			datapoints: {
				retrieve: mockDatapointsRetrieve,
				retrieveLatest: mockDatapointsRetrieveLatest,
			},
		});

		mockUseCogniteSdk = vi.fn(() => mockSdk);
		const mockContext: TimeSeriesEvidencePreviewViewModelContextType = {
			useCogniteSdk: mockUseCogniteSdk,
		};
		wrapper = ({ children }) => (
			<TimeSeriesEvidencePreviewViewModelContext.Provider value={mockContext}>
				{children}
			</TimeSeriesEvidencePreviewViewModelContext.Provider>
		);
	});

	it("starts in loading state and resolves recent datapoints with derived SVG path", async () => {
		const { result } = renderHook(
			() => useTimeSeriesEvidencePreviewViewModel(timeSeries),
			{ wrapper }
		);

		expect(mockUseCogniteSdk).toHaveBeenCalled();
		expect(result.current.loading).toBe(true);

		await waitFor(() => {
			expect(result.current.loading).toBe(false);
		});

		expect(result.current.error).toBeNull();
		expect(result.current.unit).toBe("bar");
		expect(result.current.points).toHaveLength(2);
		expect(result.current.latest).toBe(12);
		expect(result.current.range?.anchoredToLatest).toBe(false);
		expect(result.current.path).toMatch(/^M0\.0,/);
		expect(mockDatapointsRetrieveLatest).not.toHaveBeenCalled();
	});

	it("falls back to historical window anchored to latest datapoint when recent window is empty", async () => {
		mockDatapointsRetrieve
			.mockResolvedValueOnce([{ datapoints: [] }])
			.mockResolvedValueOnce([
				{
					unit: "bar",
					datapoints: [
						{ timestamp: LATEST_TIMESTAMP - 86_400_000, average: 20 },
						{ timestamp: LATEST_TIMESTAMP, average: 99 },
					],
				},
			]);

		const { result } = renderHook(
			() => useTimeSeriesEvidencePreviewViewModel(timeSeries),
			{ wrapper }
		);

		await waitFor(() => {
			expect(result.current.loading).toBe(false);
		});

		expect(mockDatapointsRetrieveLatest).toHaveBeenCalledTimes(1);
		expect(result.current.range?.anchoredToLatest).toBe(true);
		expect(result.current.points).toHaveLength(2);
		expect(result.current.latest).toBe(99);
	});

	it("sets error when time series is not found in CDF", async () => {
		mockTimeseriesRetrieve.mockResolvedValue([]);

		const { result } = renderHook(
			() => useTimeSeriesEvidencePreviewViewModel(timeSeries),
			{ wrapper }
		);

		await waitFor(() => {
			expect(result.current.loading).toBe(false);
		});

		expect(result.current.error).toBe("Time series not found in CDF.");
		expect(result.current.points).toHaveLength(0);
	});

	it("sets error when SDK throws", async () => {
		mockTimeseriesRetrieve.mockRejectedValue(new Error("Network timeout"));

		const { result } = renderHook(
			() => useTimeSeriesEvidencePreviewViewModel(timeSeries),
			{ wrapper }
		);

		await waitFor(() => {
			expect(result.current.loading).toBe(false);
		});

		expect(result.current.error).toBe("Network timeout");
	});

	it("schedules SDK calls through cdfTaskRunner and retries 429 responses", async () => {
		const scheduleSpy = vi.spyOn(cdfTaskRunner, "schedule");
		mockTimeseriesRetrieve
			.mockRejectedValueOnce(
				new HttpError(
					429,
					{ error: { code: 429, message: "Too Many Requests" } },
					{ "retry-after": "0" }
				)
			)
			.mockResolvedValueOnce([{ id: 1, unit: "bar" }]);
		mockDatapointsRetrieve
			.mockRejectedValueOnce(
				new HttpError(
					429,
					{ error: { code: 429, message: "Too Many Requests" } },
					{ "retry-after": "0" }
				)
			)
			.mockResolvedValueOnce([{ datapoints: [] }])
			.mockResolvedValueOnce([
				{
					unit: "bar",
					datapoints: [
						{ timestamp: LATEST_TIMESTAMP - 86_400_000, average: 20 },
						{ timestamp: LATEST_TIMESTAMP, average: 99 },
					],
				},
			]);
		mockDatapointsRetrieveLatest
			.mockRejectedValueOnce(
				new HttpError(
					429,
					{ error: { code: 429, message: "Too Many Requests" } },
					{ "retry-after": "0" }
				)
			)
			.mockResolvedValueOnce([
				{
					unit: "bar",
					datapoints: [{ timestamp: LATEST_TIMESTAMP, value: 99 }],
				},
			]);

		const { result } = renderHook(
			() => useTimeSeriesEvidencePreviewViewModel(timeSeries),
			{ wrapper }
		);

		await waitFor(() => {
			expect(result.current.loading).toBe(false);
		});

		expect(scheduleSpy).toHaveBeenCalled();
		expect(result.current.error).toBeNull();
		expect(mockTimeseriesRetrieve).toHaveBeenCalledTimes(2);
		expect(mockDatapointsRetrieve).toHaveBeenCalledTimes(3);
		expect(mockDatapointsRetrieveLatest).toHaveBeenCalledTimes(2);
		expect(result.current.latest).toBe(99);
	});

	it("uses config.limits.timeSeriesPreviewDays for previewDays and range window", async () => {
		installAppConfig(
			createMockAppConfigWithLimits({ timeSeriesPreviewDays: 14 })
		);

		const { result } = renderHook(
			() => useTimeSeriesEvidencePreviewViewModel(timeSeries),
			{ wrapper }
		);

		await waitFor(() => {
			expect(result.current.loading).toBe(false);
		});

		expect(result.current.previewDays).toBe(14);
		expect(result.current.range).not.toBeNull();
		if (result.current.range) {
			const spanDays =
				(result.current.range.end.getTime() -
					result.current.range.start.getTime()) /
				86_400_000;
			expect(spanDays).toBeCloseTo(14, 1);
		}
	});
});

afterEach(() => {
	vi.restoreAllMocks();
	installAppConfig(createMockAppConfig());
});
