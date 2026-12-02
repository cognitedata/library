/**
 * Application configuration loaded from the RCA config node.
 *
 * Hooks read config through {@link useAppConfig}. Plain functions take an
 * optional AppConfig argument and fall back with {@link resolveAppConfig}.
 */

export { AppConfigGate } from "./AppConfigGate";
export { AppConfigProvider, useAppConfig } from "./context";
export { AppConfigError } from "./errors";
export {
	getAppConfig,
	installAppConfig,
	loadAppConfig,
	resolveAppConfig,
} from "./load";
export { renderPromptTemplate } from "./prompt-template";
export type {
	AppConfig,
	OptionalViewKey,
	PromptKey,
	RequiredViewKey,
	ViewKey,
	ViewMapping,
	ViewReferenceConfig,
} from "./types";
