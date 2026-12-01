import { renderHook } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

// ---- Mocks ----

const mockSdk = {
	project: "test-project",
	getBaseUrl: () => "https://api.test.com",
	getDefaultRequestHeaders: () => ({ Authorization: "Bearer test" }),
};

let currentSdk: typeof mockSdk | null = mockSdk;

// useSDK is a thin wrapper around the host hook; this file is what proves that wiring.
vi.mock("@cognite/app-sdk/react", () => ({
	useCogniteSdk: () => currentSdk,
}));

import { useSDK } from "./index";

describe("useSDK", () => {
	it("returns sdk from useCogniteSdk", () => {
		const { result } = renderHook(() => useSDK());

		expect(result.current.sdk).toBe(mockSdk);
	});

	it("returns isLoading as false when sdk is available", () => {
		const { result } = renderHook(() => useSDK());

		expect(result.current.isLoading).toBe(false);
	});
});

describe("useSDK (null sdk)", () => {
	beforeEach(() => {
		currentSdk = null;
	});

	afterEach(() => {
		currentSdk = mockSdk;
	});

	it("returns null sdk when useCogniteSdk is unavailable", () => {
		const { result } = renderHook(() => useSDK());

		expect(result.current.sdk).toBeNull();
	});

	it("returns isLoading as true when sdk is null", () => {
		const { result } = renderHook(() => useSDK());

		expect(result.current.isLoading).toBe(true);
	});
});
