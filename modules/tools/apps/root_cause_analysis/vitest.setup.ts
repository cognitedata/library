import "@testing-library/jest-dom/vitest";
import type { ReactNode } from "react";
import { vi } from "vitest";
import rawAppConfig from "./src/__mocks__/app-config.fixture.json";
import { installAppConfig, loadAppConfig } from "./src/app-config/load";

// Tests read the same config the shipped node resolves to (see toolkit-drift.test.ts).
installAppConfig(loadAppConfig(rawAppConfig));

if (typeof window !== "undefined" && typeof window.print !== "function") {
	window.print = vi.fn();
}

// Global stub for Fusion host SDK — override per test with vi.mocked(useCogniteSdk).
vi.mock("@cognite/app-sdk/react", () => ({
	CogniteSdkProvider: ({ children }: { children: ReactNode }) => children,
	useCogniteSdk: vi.fn(() => ({ project: "test-project" })),
}));
