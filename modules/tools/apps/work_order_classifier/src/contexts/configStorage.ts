import type { ConfigData } from "../types";
import { configFromDict, configToDict, getDefaultConfig } from "../types";

const STORAGE_KEY = "work_order_classifier_config";

export function loadConfigFromStorage(): ConfigData {
	try {
		const raw = localStorage.getItem(STORAGE_KEY);
		if (!raw) return { ...getDefaultConfig() };
		const data = JSON.parse(raw) as Record<string, unknown>;
		return configFromDict(data);
	} catch {
		return { ...getDefaultConfig() };
	}
}

/** Stamps last_updated, persists to localStorage, and returns the updated config. */
export function saveConfigToStorage(data: ConfigData): ConfigData {
	const updated = { ...data, last_updated: new Date().toISOString() };
	localStorage.setItem(STORAGE_KEY, JSON.stringify(configToDict(updated)));
	return updated;
}

/** Returns true when the config is still at empty defaults (no user customisation). */
export function isDefaultConfig(cfg: ConfigData): boolean {
	return cfg.model_space === null && cfg.asset_classes.length === 0;
}
