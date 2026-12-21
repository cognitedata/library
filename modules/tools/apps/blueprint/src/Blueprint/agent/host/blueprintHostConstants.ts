import { getAppConfig } from "@/app-config";

/**
 * The Atlas server and its blueprint summary resource are named after the app's externalId
 * from the installed config node (`app.externalId`), matching the Agent YAML instructions.
 */
export function blueprintAgentServerUri(): string {
  return `${getAppConfig().app.externalId}://blueprint`;
}

export function blueprintAgentResourceUri(): string {
  return `${blueprintAgentServerUri()}/summary`;
}
