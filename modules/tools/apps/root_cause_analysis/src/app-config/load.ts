/**
 * Load and cache the RCA config node.
 * API modules should accept an optional AppConfig override and fall back
 * through {@link resolveAppConfig}, not import individual constants.
 */

import { AppConfigError } from "./errors";
import { parseConfigNode } from "./schema";
import type { AppConfig } from "./types";

export function loadAppConfig(raw: unknown): AppConfig {
	const {
		schemaVersion: _version,
		name: _name,
		description: _description,
		...config
	} = parseConfigNode(raw);
	return config;
}

let installed: AppConfig | undefined;

/** Stores a parsed config. The view model calls this after a successful load. */
export function installAppConfig(config: AppConfig): AppConfig {
	installed = config;
	return installed;
}

/** Parsed config node. The same object is reused for the life of the page. */
export function getAppConfig(): AppConfig {
	if (!installed) {
		throw new AppConfigError(["RCA config has not been loaded yet"]);
	}
	return installed;
}

/** Factory default: explicit override wins, otherwise the loaded config node. */
export function resolveAppConfig(override?: AppConfig): AppConfig {
	return override ?? getAppConfig();
}
