import { currentAppIdentity } from "@/config/app-identity";

/**
 * The Atlas server and its blueprint summary resource are named after the app's id in the
 * project it runs in (`currentAppIdentity`), the same id the agent instructions use
 * (`{{APP_EXTERNAL_ID}}`, resolved per project when the agent is deployed): `<id>://` on
 * a project that overrides it, `blueprint://` everywhere else.
 */
export function blueprintAgentServerUri(project?: string): string {
  return `${currentAppIdentity(project).externalId}://blueprint`;
}

export function blueprintAgentResourceUri(project?: string): string {
  return `${blueprintAgentServerUri(project)}/summary`;
}
