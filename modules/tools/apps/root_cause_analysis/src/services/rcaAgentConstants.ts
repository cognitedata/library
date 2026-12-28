import { resolveAppConfig } from "@/app-config/load";
import type { AppConfig } from "@/app-config/types";

export function getRcaAgentServerUri(config?: AppConfig): string {
	return resolveAppConfig(config).agents.resourceServerUri;
}

export function getRcaDraftResourceUri(config?: AppConfig): string {
	return `${getRcaAgentServerUri(config)}://rca-draft`;
}
