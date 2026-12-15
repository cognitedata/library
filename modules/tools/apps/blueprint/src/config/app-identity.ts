/**
 * Runtime app identity (name, externalId, description) from the installed Blueprint config node.
 * `appIdentity(json, project)` remains for deploy-time / unit-test inspection of `app.json`.
 */
import { getAppConfig } from "@/app-config";
import { applyProjectOverrides } from "./project-overrides";

export type AppIdentity = { name: string; externalId: string; description: string };

/** What the app is called where no project says otherwise. */
export const DEFAULT_APP_IDENTITY: Readonly<AppIdentity> = Object.freeze({
  name: "Blueprint",
  externalId: "blueprint",
  description: "Blueprint application",
});

type IdentitySource = {
  name?: unknown;
  externalId?: unknown;
  description?: unknown;
  projectOverrides?: unknown;
};

const text = (value: unknown) =>
  typeof value === "string" && value.trim() ? value.trim() : undefined;

export function appIdentity(json: IdentitySource, project: string | undefined): AppIdentity {
  const resolved = applyProjectOverrides(json, project);
  return {
    name: text(resolved.name) ?? DEFAULT_APP_IDENTITY.name,
    externalId: text(resolved.externalId) ?? DEFAULT_APP_IDENTITY.externalId,
    description: text(resolved.description) ?? DEFAULT_APP_IDENTITY.description,
  };
}

/** Runtime app identity from the installed `blueprint_config` node. */
export function currentAppIdentity(_project?: string): AppIdentity {
  const { name, externalId, description } = getAppConfig().app;
  return { name, externalId, description };
}
