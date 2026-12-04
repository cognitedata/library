import { afterEach, describe, expect, it, vi } from "vitest";
import { DEFAULT_NODE_PROPERTIES } from "@/__mocks__/defaultNodeProperties";
import {
	clearAppConfig,
	parseAppConfig,
	setAppConfig,
} from "@/config/appConfig";
import { createInitialOperationsState } from "./types";

describe("createInitialOperationsState (C15, X10)", () => {
	afterEach(() => {
		vi.useRealTimers();
		setAppConfig(parseAppConfig(DEFAULT_NODE_PROPERTIES));
	});

	it("normalizes summaryPeriodStart and summaryPeriodEnd to local start-of-day (C15)", () => {
		vi.useFakeTimers();
		vi.setSystemTime(new Date(2026, 0, 15, 14, 35, 22, 500));
		setAppConfig(parseAppConfig(DEFAULT_NODE_PROPERTIES));

		const initial = createInitialOperationsState();

		expect(initial.summaryPeriodStart.getHours()).toBe(0);
		expect(initial.summaryPeriodStart.getMinutes()).toBe(0);
		expect(initial.summaryPeriodStart.getSeconds()).toBe(0);
		expect(initial.summaryPeriodStart.getMilliseconds()).toBe(0);

		expect(initial.summaryPeriodEnd.getHours()).toBe(0);
		expect(initial.summaryPeriodEnd.getMinutes()).toBe(0);
		expect(initial.summaryPeriodEnd.getSeconds()).toBe(0);
		expect(initial.summaryPeriodEnd.getMilliseconds()).toBe(0);
	});

	it("hydrates initial summaryContents and period length from the loaded config node (X10)", () => {
		vi.useFakeTimers();
		vi.setSystemTime(new Date(2026, 0, 15, 14, 35, 0, 0));

		const customConfig = parseAppConfig(DEFAULT_NODE_PROPERTIES);
		customConfig.defaults.summaryPeriodDays = 5;
		customConfig.dataTypes.assets.enabledByDefault = true;
		customConfig.dataTypes.files.enabledByDefault = false;
		customConfig.dataTypes.work_orders.enabledByDefault = true;
		customConfig.dataTypes.time_series.enabledByDefault = false;
		customConfig.dataTypes.equipment.enabledByDefault = false;
		setAppConfig(customConfig);

		const initial = createInitialOperationsState();

		expect(initial.summaryContents).toEqual({
			assets: true,
			files: false,
			work_orders: true,
			time_series: false,
			equipment: false,
		});
		// 5-day inclusive period ending 2026-01-15 starts on 2026-01-11
		expect(initial.summaryPeriodStart).toEqual(
			new Date(2026, 0, 11, 0, 0, 0, 0)
		);
		expect(initial.summaryPeriodEnd).toEqual(new Date(2026, 0, 15, 0, 0, 0, 0));
	});

	it("falls back safely when app config is not loaded in isolated unit tests (X10)", () => {
		vi.useFakeTimers();
		vi.setSystemTime(new Date(2026, 0, 15, 14, 35, 0, 0));
		clearAppConfig();

		const initial = createInitialOperationsState();

		expect(initial.summaryContents).toEqual({
			assets: true,
			files: true,
			work_orders: true,
			time_series: true,
			equipment: true,
		});
		expect(initial.summaryPeriodStart).toEqual(
			new Date(2026, 0, 15, 0, 0, 0, 0)
		);
		expect(initial.summaryPeriodEnd).toEqual(new Date(2026, 0, 15, 0, 0, 0, 0));
	});
});
