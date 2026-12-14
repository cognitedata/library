/**
 * The app's name, id and description for the project it runs in: the base values in app.json,
 * with `projectOverrides.<project>` merged over them ("Blueprint" unless a project sets its own).
 * scripts/lib/app-identity.mjs is its twin for the deploy scripts.
 *
 * Read the identity only through here (Atlas server URIs, share links, the tab title), never
 * `appJson.name` / `appJson.externalId` directly.
 */
import appJson from "../../app.json";

import { getRuntimeProject } from "./deployment";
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

/** The identity for `project`, or for the project the app runs in (base values until known). */
export function currentAppIdentity(project: string | undefined = getRuntimeProject()): AppIdentity {
  return appIdentity(appJson as IdentitySource, project);
}
