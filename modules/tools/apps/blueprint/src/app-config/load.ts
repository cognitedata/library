import { AppConfigError } from "./errors";
import type { AppConfig } from "./types";
import { parseConfigNode } from "./validate";

export function loadAppConfig(raw: unknown): AppConfig {
  return parseConfigNode(raw);
}

let installed: AppConfig | undefined;

/** Stores a parsed config. Called by AppConfigGate after a successful load. */
export function installAppConfig(config: AppConfig): AppConfig {
  installed = config;
  return installed;
}

/** Clears the installed config (for unit tests). */
export function resetAppConfigForTests(): void {
  installed = undefined;
}

/** Returns the installed config node, or throws if not yet loaded. */
export function getAppConfig(): AppConfig {
  if (!installed) {
    throw new AppConfigError(["Blueprint config has not been loaded yet"]);
  }
  return installed;
}

/** Returns an explicit override if provided, otherwise the installed config node. */
export function resolveAppConfig(override?: AppConfig): AppConfig {
  return override ?? getAppConfig();
}
