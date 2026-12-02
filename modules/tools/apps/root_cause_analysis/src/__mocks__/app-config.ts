/** Test factory for the RCA config node: the shipped fixture plus optional section overrides. */

import { loadAppConfig } from "../app-config/load";
import type { AppConfig } from "../app-config/types";
import rawConfig from "./app-config.fixture.json";

/** Fixture with some limits replaced. */
export function createMockAppConfigWithLimits(
	limits: Partial<AppConfig["limits"]>
): AppConfig {
	const base = createMockAppConfig();
	return createMockAppConfig({ limits: { ...base.limits, ...limits } });
}

/** Fixture with some prompt templates replaced. */
export function createMockAppConfigWithPrompts(
	prompts: Partial<AppConfig["prompts"]>
): AppConfig {
	const base = createMockAppConfig();
	return createMockAppConfig({ prompts: { ...base.prompts, ...prompts } });
}

/** Fixture plus the optional incident
 and LIMS views, which the shipped node leaves out. */
export function createMockAppConfigWithOptionalViews(): AppConfig {
	const base = createMockAppConfig();
	return createMockAppConfig({
		dataModel: {
			views: {
				...base.dataModel.views,
				incident: { space: "inc_space", externalId: "Incident", version: "v1" },
				limsSamplePoint: {
					space: "lims_space",
					externalId: "LimsSamplePoint",
					version: "v1",
				},
				limsResult: {
					space: "lims_space",
					externalId: "LimsResult",
					version: "v1",
				},
			},
		},
	});
}

export function createMockAppConfig(
	overrides: Partial<AppConfig> = {}
): AppConfig {
	return { ...loadAppConfig(structuredClone(rawConfig)), ...overrides };
}
