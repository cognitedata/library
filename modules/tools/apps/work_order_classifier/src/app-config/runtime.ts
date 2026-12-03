import type { AppConfig } from "./appConfig";

let current: AppConfig | null = null;

/** Stores the config loaded by `AppConfigProvider` before children render. */
export function setAppConfig(config: AppConfig): void {
	current = config;
}

export function clearAppConfig(): void {
	current = null;
}

/**
 * Returns the loaded config.
 * Throws when called before `AppConfigProvider` has finished loading.
 */
export function getAppConfig(): AppConfig {
	if (!current) {
		throw new Error(
			"App config is not loaded. Call this after AppConfigProvider has rendered its children."
		);
	}
	return current;
}
