import { useCogniteSdk } from "@cognite/app-sdk/react";
import { QueryClientProvider } from "@tanstack/react-query";
import { render, screen, waitFor } from "@testing-library/react";
import type { ReactElement } from "react";
import { describe, expect, it, vi } from "vitest";

import { createTestQueryClient } from "@/test/createTestQueryClient";
import { TimeSeriesEvidencePreview } from "./TimeSeriesEvidencePreview";

function renderWithQueryClient(ui: ReactElement) {
	const queryClient = createTestQueryClient();
	const result = render(
		<QueryClientProvider client={queryClient}>{ui}</QueryClientProvider>
	);
	return {
		...result,
		rerender: (nextUi: ReactElement) =>
			result.rerender(
				<QueryClientProvider client={queryClient}>{nextUi}</QueryClientProvider>
			),
	};
}

const mockTimeseriesRetrieve = vi.fn();
const mockDatapointsRetrieve = vi.fn();
const mockDatapointsRetrieveLatest = vi.fn();

const mockSdk = {
	timeseries: { retrieve: mockTimeseriesRetrieve },
	datapoints: {
		retrieve: mockDatapointsRetrieve,
		retrieveLatest: mockDatapointsRetrieveLatest,
	},
};

const mockUseCogniteSdk = vi.mocked(useCogniteSdk);

const LATEST_TIMESTAMP = Date.parse("2024-03-15T10:30:00Z");

describe(TimeSeriesEvidencePreview.name, () => {
	const timeSeries = { space: "test-space", externalId: "ts-pressure-001" };

	beforeEach(() => {
		mockUseCogniteSdk.mockReturnValue(mockSdk as never);
		mockTimeseriesRetrieve.mockReset();
		mockDatapointsRetrieve.mockReset();
		mockDatapointsRetrieveLatest.mockReset();
		mockTimeseriesRetrieve.mockResolvedValue([{ id: 1, unit: "bar" }]);
		mockDatapointsRetrieve.mockResolvedValue([
			{
				unit: "bar",
				datapoints: [
					{ timestamp: 1, average: 10 },
					{ timestamp: 2, average: 12 },
				],
			},
		]);
		mockDatapointsRetrieveLatest.mockResolvedValue([
			{
				unit: "bar",
				datapoints: [{ timestamp: LATEST_TIMESTAMP, value: 99 }],
			},
		]);
	});

	it("retrieves aggregated DM datapoints for the last seven days", async () => {
		renderWithQueryClient(
			<TimeSeriesEvidencePreview timeSeries={timeSeries} />
		);

		await waitFor(() => {
			expect(mockDatapointsRetrieve).toHaveBeenCalledTimes(1);
		});

		const request = mockDatapointsRetrieve.mock.calls[0]?.[0] as {
			start: number;
			end: number;
		};
		const sevenDaysMs = 7 * 24 * 60 * 60 * 1000;
		expect(request.end - request.start).toBe(sevenDaysMs);
		expect(mockDatapointsRetrieveLatest).not.toHaveBeenCalled();
	});

	it("renders chart with visible start and end dates", async () => {
		renderWithQueryClient(
			<TimeSeriesEvidencePreview timeSeries={timeSeries} />
		);

		await waitFor(() => {
			expect(screen.getByText(/2 points/)).toBeInTheDocument();
		});

		expect(screen.getByTestId("chart-range-start").textContent).toBeTruthy();
		expect(screen.getByTestId("chart-range-end").textContent).toBeTruthy();
		expect(screen.getByText(/–/)).toBeInTheDocument();
		expect(screen.getByText(/latest 12/)).toBeInTheDocument();
	});

	it("fetches seven days ending at latest data when the recent window is empty", async () => {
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

		renderWithQueryClient(
			<TimeSeriesEvidencePreview timeSeries={timeSeries} />
		);

		await waitFor(() => {
			expect(mockDatapointsRetrieveLatest).toHaveBeenCalled();
		});

		await waitFor(() => {
			expect(mockDatapointsRetrieve).toHaveBeenCalledTimes(2);
		});

		const historicalRequest = mockDatapointsRetrieve.mock.calls[1]?.[0] as {
			start: number;
			end: number;
		};
		expect(historicalRequest.end).toBe(LATEST_TIMESTAMP);
		expect(historicalRequest.end - historicalRequest.start).toBe(
			7 * 24 * 60 * 60 * 1000
		);

		expect(
			screen.getByText(
				/historical window ending at the latest available datapoint/i
			)
		).toBeInTheDocument();
		expect(screen.getByText(/2 points/)).toBeInTheDocument();
		expect(screen.getByText(/latest 99/)).toBeInTheDocument();
		expect(screen.getByTestId("chart-range-end").textContent).toMatch(/Mar/i);
	});

	it("shows loading state when switching to a different time series", async () => {
		const first = { space: "test-space", externalId: "ts-pressure-001" };
		const second = { space: "test-space", externalId: "ts-pressure-002" };

		const { rerender } = renderWithQueryClient(
			<TimeSeriesEvidencePreview timeSeries={first} />
		);

		await waitFor(() => {
			expect(screen.getByText(/2 points/)).toBeInTheDocument();
		});

		rerender(<TimeSeriesEvidencePreview timeSeries={second} />);

		expect(screen.getByText(/Loading time series/)).toBeInTheDocument();
	});

	it("shows not-found message when time series is missing", async () => {
		mockTimeseriesRetrieve.mockResolvedValue([]);

		renderWithQueryClient(
			<TimeSeriesEvidencePreview timeSeries={timeSeries} />
		);

		await waitFor(() => {
			expect(
				screen.getByText("Time series not found in CDF.")
			).toBeInTheDocument();
		});
	});
});
