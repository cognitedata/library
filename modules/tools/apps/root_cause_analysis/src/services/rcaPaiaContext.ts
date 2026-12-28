import { resolveAppConfig } from "@/app-config/load";
import type { AppConfig } from "@/app-config/types";

export function buildRcaPaiaResourceText(
	rcaText: string,
	config?: AppConfig
): string {
	const trimmed = rcaText.trim();
	if (!trimmed) {
		throw new Error("RCA report text is required for PAIA resources.");
	}

	const { askAtlasContextPrefix, askAtlasContextSuffix } =
		resolveAppConfig(config).prompts;
	return `${askAtlasContextPrefix}\n${trimmed}\n${askAtlasContextSuffix}`;
}

export function buildRcaPaiaVisibleSeedMessage(config?: AppConfig): string {
	return resolveAppConfig(config).prompts.askAtlasSeedMessage;
}
