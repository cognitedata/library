/**
 * The Fusion URLs for the local dev server, per project, with each project's own app id
 * (app-identity.mjs). Replaces the SDK's fusionOpenPlugin, which reads only the top-level
 * `externalId` and the first deployment: here a project that overrides the id opens
 * `development/<its id>/…` and any other project `development/blueprint/…`, matching the app record Fusion names the tab
 * after.
 */
import { spawn } from "node:child_process";
import fs from "node:fs";
import path from "node:path";

import { appIdentity } from "./app-identity.mjs";

/** Fusion's path for apps under development, as the SDK builds it. */
const DEVELOPMENT_PATH = "/custom-apps/development";

/**
 * @param {{ org?: string, project?: string, baseUrl?: string }} deployment
 * @param {string} externalId
 * @param {number | string} port
 * @returns {string | undefined}
 */
export function fusionDevUrl(deployment, externalId, port) {
  const { org, project, baseUrl } = deployment;
  if (!org || !project || !baseUrl) return undefined;
  const cluster = new URL(baseUrl).hostname;
  return `https://${org}.fusion.cognite.com/${project}${DEVELOPMENT_PATH}/${externalId}/${port}?cluster=${cluster}&workspace=flows&probe=true`;
}

/**
 * One URL per deployment in app.json, then the id any other project uses.
 *
 * @param {{ deployments?: Array<{ org?: string, project?: string, baseUrl?: string }> }} appJson
 * @param {number | string} port
 */
export function fusionDevUrls(appJson, port) {
  const listed = (appJson.deployments ?? [])
    .map((deployment) => ({
      project: deployment.project ?? "",
      url: fusionDevUrl(deployment, appIdentity(appJson, deployment.project).externalId, port),
    }))
    .filter((entry) => entry.url);
  const otherId = appIdentity(appJson, undefined).externalId;
  return {
    listed,
    other: `https://<org>.fusion.cognite.com/<project>${DEVELOPMENT_PATH}/${otherId}/${port}?cluster=<cluster>&workspace=flows&probe=true`,
  };
}

/** The command that opens a URL in the browser, as the SDK's plugin runs it. */
export function openUrlCommand(url, platform = process.platform) {
  if (platform === "darwin") return { command: "open", args: [url] };
  if (platform === "win32") return { command: "cmd", args: ["/c", "start", "", `"${url}"`] };
  return { command: "xdg-open", args: [url] };
}

/**
 * Vite plugin: prints the Fusion URL of every listed project and opens the first one
 * (`BROWSER=none` skips the opening).
 *
 * @param {{ root?: string }} [options]
 */
export function fusionDevUrlPlugin({ root = process.cwd() } = {}) {
  return {
    name: "fusion-dev-url",
    /** @param {any} server */
    configureServer(server) {
      const printLocal = server.printUrls?.bind(server);
      server.printUrls = () => {
        printLocal?.();
        const address = server.httpServer?.address();
        const port = address && typeof address === "object" ? address.port : 3001;
        let appJson;
        try {
          appJson = JSON.parse(fs.readFileSync(path.join(root, "app.json"), "utf8"));
        } catch {
          server.config.logger.warn("  ➜  No valid app.json found — cannot determine Fusion URL");
          return;
        }
        const { listed, other } = fusionDevUrls(appJson, port);
        for (const { project, url } of listed) {
          server.config.logger.info(`  ➜  Fusion (${project}): ${url}`);
        }
        server.config.logger.info(`  ➜  Fusion (any other project): ${other}`);
        if (listed[0]?.url && process.env.BROWSER !== "none") {
          const { command, args } = openUrlCommand(listed[0].url);
          spawn(command, args, { stdio: "ignore", detached: true }).unref();
        }
      };
    },
  };
}
