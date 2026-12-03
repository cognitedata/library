/**
 * Tests for ServiceContext – ServiceProvider and useServices hook.
 */

import "@testing-library/jest-dom/vitest";
import { render, renderHook, screen } from "@testing-library/react";
import type { ReactNode } from "react";
import { describe, expect, it, vi } from "vitest";
import { createMockContainer } from "../hooks/__test-helpers__/createMockContainer";

// ---- Mocks ----

// ServiceProvider calls useSDK when no container is passed; the shell SDK is not under test here.
vi.mock("@/utils/react", () => ({
	useSDK: () => ({ sdk: { project: "test" } }),
}));

// Default container path is asserted via this spy. An injected container skips the factory.
vi.mock("../services/createServiceContainer", () => ({
	createServiceContainer: vi.fn(() => createMockContainer()),
}));

import { createServiceContainer } from "../services/createServiceContainer";
import { ServiceProvider, useServices } from "./ServiceContext";

// ---- Tests ----

describe("ServiceProvider", () => {
	it("renders children", () => {
		render(
			<ServiceProvider>
				<p>child content</p>
			</ServiceProvider>
		);
		expect(screen.getByText("child content")).toBeInTheDocument();
	});

	it("provides services via useServices hook", () => {
		const container = createMockContainer();
		const wrapper = ({ children }: { children: ReactNode }) => (
			<ServiceProvider container={container}>{children}</ServiceProvider>
		);

		const { result } = renderHook(() => useServices(), { wrapper });

		expect(result.current).toBe(container);
		expect(result.current.classifier).toBeDefined();
		expect(result.current.agents).toBeDefined();
		expect(result.current.config).toBeDefined();
		expect(result.current.evalSet).toBeDefined();
	});

	it("uses injected container when provided (skips createServiceContainer)", () => {
		const container = createMockContainer();
		vi.mocked(createServiceContainer).mockClear();

		const wrapper = ({ children }: { children: ReactNode }) => (
			<ServiceProvider container={container}>{children}</ServiceProvider>
		);

		const { result } = renderHook(() => useServices(), { wrapper });

		expect(result.current).toBe(container);
		expect(createServiceContainer).not.toHaveBeenCalled();
	});

	it("creates default container via createServiceContainer when no container prop", () => {
		vi.mocked(createServiceContainer).mockClear();

		render(
			<ServiceProvider>
				<p>test</p>
			</ServiceProvider>
		);

		expect(createServiceContainer).toHaveBeenCalledOnce();
		expect(createServiceContainer).toHaveBeenCalledWith(expect.any(Function));
	});
});

describe("useServices", () => {
	it("throws when used outside ServiceProvider", () => {
		// Suppress React error boundary console noise
		const consoleSpy = vi.spyOn(console, "error").mockImplementation(() => {});

		expect(() => {
			renderHook(() => useServices());
		}).toThrow("useServices must be used within ServiceProvider");

		consoleSpy.mockRestore();
	});

	it("returns the same container reference across re-renders", () => {
		const container = createMockContainer();
		const wrapper = ({ children }: { children: ReactNode }) => (
			<ServiceProvider container={container}>{children}</ServiceProvider>
		);

		const { result, rerender } = renderHook(() => useServices(), { wrapper });
		const first = result.current;
		rerender();
		expect(result.current).toBe(first);
	});
});
