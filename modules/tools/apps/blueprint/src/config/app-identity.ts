/**
 * Runtime app identity (name, externalId, description) from the installed Blueprint config node.
 */
import { getAppConfig } from "@/app-config";

export type AppIdentity = { name: string; externalId: string; description: string };

/** Runtime app identity from the installed `blueprint_config` node. */
export function currentAppIdentity(_project?: string): AppIdentity {
  const { name, externalId, description } = getAppConfig().app;
  return { name, externalId, description };
}
