/** Test factory for the RCA config node: the shipped fixture plus optional section overrides. */

import { loadAppConfig } from "../app-config/load";
import type { AppConfig } from "../app-config/types";
import rawConfig from "./app-config.fixture.json";

/** Fixture with one top-level config section partially overridden. */
export function createMockAppConfigWith<K extends keyof AppConfig>(
	section: K,
	partial: Partial<AppConfig[K]>
): AppConfig {
	const base = createMockAppConfig();
	return createMockAppConfig({
		[section]: { ...base[section], ...partial },
	});
}

/** Fixture with some limits replaced. */
export function createMockAppConfigWithLimits(
	limits: Partial<AppConfig["limits"]>
): AppConfig {
	return createMockAppConfigWith("limits", limits);
}

/** Fixture with some prompt templates replaced. */
export function createMockAppConfigWithPrompts(
	prompts: Partial<AppConfig["prompts"]>
): AppConfig {
	return createMockAppConfigWith("prompts", prompts);
}

export function createMockAppConfig(
	overrides: Partial<AppConfig> = {}
): AppConfig {
	return { ...loadAppConfig(structuredClone(rawConfig)), ...overrides };
}
