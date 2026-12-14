/**
 * The app's name, id and description for one project: the base values in app.json,
 * with `projectOverrides.<project>` merged over them. Twin of src/config/app-identity.ts.
 *
 * The Cognite CLI reads only the top-level `name` / `externalId` / `description` of the
 * app.json in its working folder, so every CLI call goes through scripts/app-cli.mjs,
 * which hands it this resolved identity.
 */
import { applyProjectOverrides } from "./project-overrides.mjs";

/** What the app is called where no project says otherwise. */
export const DEFAULT_APP_IDENTITY = Object.freeze({
  name: "Blueprint",
  externalId: "blueprint",
  description: "Blueprint application",
});

/** @param {unknown} value */
const text = (value) => (typeof value === "string" && value.trim() ? value.trim() : undefined);

/**
 * @param {{ name?: unknown, externalId?: unknown, description?: unknown, projectOverrides?: unknown }} appJson
 * @param {string | undefined} project
 * @returns {{ name: string, externalId: string, description: string }}
 */
export function appIdentity(appJson, project) {
  const resolved = applyProjectOverrides(appJson, project);
  return {
    name: text(resolved.name) ?? DEFAULT_APP_IDENTITY.name,
    externalId: text(resolved.externalId) ?? DEFAULT_APP_IDENTITY.externalId,
    description: text(resolved.description) ?? DEFAULT_APP_IDENTITY.description,
  };
}

/**
 * app.json for one project, as the Cognite CLI should see it: the resolved identity at the
 * top level, everything else as written.
 *
 * @template {Record<string, unknown>} T
 * @param {T} appJson
 * @param {string} project
 * @returns {T}
 */
export function appJsonForProject(appJson, project) {
  return { ...appJson, ...appIdentity(appJson, project) };
}
